package parcel

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"io.translab/tantor-agent/internal/client"
	"io.translab/tantor-agent/internal/config"
	"io.translab/tantor-agent/internal/executor"
	"io.translab/tantor-agent/internal/taskvalidate"
	"io.translab/tantor-agent/pkg/api"
	"io.translab/tantor-agent/pkg/artifactwork"
	"io.translab/tantor-agent/pkg/checksum"
	"io.translab/tantor-agent/pkg/javaupgrade"
)

const defaultParcelDir = "/srv/apps/tantor/parcels"

type Deployer struct {
	cfg    *config.Config
	client *client.APIClient
	exec   executor.Executor
}

func NewDeployer(cfg *config.Config, client *client.APIClient, exec executor.Executor) *Deployer {
	return &Deployer{cfg: cfg, client: client, exec: exec}
}

func (d *Deployer) Distribute(ctx context.Context, t *api.Task) (output string, resultErr error) {
	var logs strings.Builder
	log := func(msg string, args ...interface{}) {
		logs.WriteString(fmt.Sprintf(msg, args...) + "\n")
	}

	meta := parcelMeta(t)
	if err := validateParcelMeta(&meta); err != nil {
		return logs.String(), err
	}
	var javaSpec javaupgrade.ArchiveSpec
	if meta.ServiceType == "java" {
		var specErr error
		javaSpec, specErr = javaupgrade.ResolveArchiveSpec(meta.BaseDir, meta.ArtifactID, meta.FileName, meta.PackageFormat)
		if specErr != nil {
			return logs.String(), specErr
		}
	}
	log("Starting parcel distribution for %s %s", meta.ServiceType, meta.Version)

	if t.ArtifactURL == "" {
		return logs.String(), fmt.Errorf("artifact URL is required")
	}
	if err := os.MkdirAll(d.cfg.Paths.ArtifactsDir, 0755); err != nil {
		return logs.String(), fmt.Errorf("failed to prepare artifact cache: %w", err)
	}

	workspace, err := artifactwork.New(d.cfg.Paths.ArtifactsDir, artifactwork.Owner{TaskID: t.TaskID})
	if err != nil {
		return logs.String(), err
	}
	defer func() {
		if err := workspace.Close(); err != nil {
			output += "\n[WARN] Parcel transfer staging cleanup failed: " + err.Error()
		}
	}()
	downloadName := fmt.Sprintf("parcel_%s_%s.tgz", meta.ServiceType, meta.Version)
	if meta.ServiceType == "java" {
		downloadName = javaSpec.FileName
	}
	downloadPath := filepath.Join(workspace.Dir(), downloadName)
	log("Downloading parcel %s (%s) to %s", meta.ArtifactID, downloadName, downloadPath)
	downloadedChecksum, err := d.client.DownloadArtifact(t.ArtifactURL, downloadPath)
	if err != nil {
		return logs.String(), fmt.Errorf("failed to download parcel: %w", err)
	}

	expectedChecksum := firstNonEmpty(t.Checksum, t.Parameters["checksum"])
	if meta.ServiceType == "java" && expectedChecksum == "" {
		return logs.String(), fmt.Errorf("an approved SHA-256 checksum is required for JDK distribution")
	}
	expectedChecksum = firstNonEmpty(expectedChecksum, downloadedChecksum)
	if expectedChecksum != "" {
		if err := checksum.VerifySHA256(downloadPath, expectedChecksum); err != nil {
			return logs.String(), fmt.Errorf("checksum verification failed: %w", err)
		}
		log("Checksum verified successfully")
	}

	if meta.ServiceType == "java" {
		stagedVersion := ""
		if javaSpec.Format == javaupgrade.PackageFormatRPM {
			stagedVersion = meta.Version
		}
		if err := javaupgrade.ValidateStagedPackage(downloadPath, javaSpec.Format, stagedVersion); err != nil {
			return logs.String(), fmt.Errorf("JDK package format validation failed: %w", err)
		}
		log("Verified JDK package format %s (%s)", javaSpec.Format, javaSpec.FileName)
	}

	if err := d.prepareBaseDirs(ctx, meta); err != nil {
		return logs.String(), err
	}

	if meta.ServiceType == "java" {
		destination := javaSpec.Path
		tmpDest := filepath.Join(filepath.Dir(destination), fmt.Sprintf(".%s.tmp-%s", filepath.Base(destination), safeSegment(t.TaskID)))
		if _, stderr, err := d.exec.RunSudo(ctx, "install", "-m", "0644", "--", downloadPath, tmpDest); err != nil {
			_, _, _ = d.exec.RunSudo(ctx, "rm", "-f", "--", tmpDest)
			return logs.String(), fmt.Errorf("failed to stage JDK package: %w: %s", err, stderr)
		}
		if _, stderr, err := d.exec.RunSudo(ctx, "mv", "-f", "--", tmpDest, destination); err != nil {
			_, _, _ = d.exec.RunSudo(ctx, "rm", "-f", "--", tmpDest)
			return logs.String(), fmt.Errorf("failed to publish JDK package: %w: %s", err, stderr)
		}
		log("JDK package %s (%s) staged at %s", javaSpec.FileName, javaSpec.Format, destination)
		return logs.String(), nil
	}

	tmpDir := filepath.Join(meta.BaseDir, ".tmp", t.TaskID)
	installDir := meta.InstallDir()
	parentDir := filepath.Dir(installDir)
	cachePath := filepath.Join(meta.BaseDir, ".downloads", filepath.Base(downloadPath))

	commands := []struct {
		name string
		args []string
	}{
		{"rm", []string{"-rf", "--", tmpDir, installDir}},
		{"mkdir", []string{"-p", "--", tmpDir, parentDir, filepath.Dir(cachePath)}},
		{"tar", []string{"-xzf", downloadPath, "-C", tmpDir, "--strip-components=1"}},
		{"cp", []string{"--", downloadPath, cachePath}},
		{"chmod", []string{"-R", "a+rX", "--", tmpDir}},
		{"find", []string{filepath.Join(tmpDir, "bin"), "-type", "f", "-name", "*.sh", "-exec", "chmod", "a+x", "{}", "+"}},
	}
	for _, command := range commands {
		if out, errOut, err := d.exec.RunSudo(ctx, command.name, command.args...); err != nil {
			return logs.String(), fmt.Errorf("failed to extract parcel with %s: %w, out: %s, err: %s", command.name, err, out, errOut)
		}
	}

	if out, errOut, err := d.exec.RunSudo(ctx, "mv", tmpDir, installDir); err != nil {
		return logs.String(), fmt.Errorf("failed to stage parcel: %w, out: %s, err: %s", err, out, errOut)
	}

	log("Parcel distributed to %s", installDir)
	log("Cached parcel archive at %s", cachePath)
	return logs.String(), nil
}

func (d *Deployer) Activate(ctx context.Context, t *api.Task) (string, error) {
	var logs strings.Builder
	log := func(msg string, args ...interface{}) {
		logs.WriteString(fmt.Sprintf(msg, args...) + "\n")
	}

	meta := parcelMeta(t)
	if meta.ServiceType == "java" {
		return logs.String(), fmt.Errorf("use JAVA_UPGRADE to install a staged JDK")
	}
	if err := validateParcelMeta(&meta); err != nil {
		return logs.String(), err
	}
	if err := d.prepareBaseDirs(ctx, meta); err != nil {
		return logs.String(), err
	}

	target := meta.InstallDir()
	link := meta.ActiveLink()
	metadataFile := filepath.Join(meta.BaseDir, "active", meta.ServiceType+".active")
	for _, command := range []struct {
		name string
		args []string
	}{
		{"test", []string{"-d", target}},
		{"mkdir", []string{"-p", "--", filepath.Dir(link)}},
		{"ln", []string{"-sfn", "--", target, link}},
	} {
		if out, errOut, err := d.exec.RunSudo(ctx, command.name, command.args...); err != nil {
			return logs.String(), fmt.Errorf("failed to activate parcel with %s: %w, out: %s, err: %s", command.name, err, out, errOut)
		}
	}
	tempFile, err := os.CreateTemp("", "tantor-parcel-active-*")
	if err != nil {
		return logs.String(), fmt.Errorf("failed to create parcel activation metadata: %w", err)
	}
	tempName := tempFile.Name()
	defer os.Remove(tempName)
	content := fmt.Sprintf("artifact_id=%s\nservice_type=%s\nversion=%s\n", meta.ArtifactID, meta.ServiceType, meta.Version)
	if _, err = tempFile.WriteString(content); err != nil {
		_ = tempFile.Close()
		return logs.String(), fmt.Errorf("failed to write parcel activation metadata: %w", err)
	}
	if err = tempFile.Close(); err != nil {
		return logs.String(), fmt.Errorf("failed to close parcel activation metadata: %w", err)
	}
	if out, errOut, err := d.exec.RunSudo(ctx, "install", "-m", "0644", "--", tempName, metadataFile); err != nil {
		return logs.String(), fmt.Errorf("failed to install parcel activation metadata: %w, out: %s, err: %s", err, out, errOut)
	}

	log("Activated %s %s", meta.ServiceType, meta.Version)
	log("Active link: %s -> %s", link, target)
	return logs.String(), nil
}

func (d *Deployer) Deactivate(ctx context.Context, t *api.Task) (string, error) {
	var logs strings.Builder
	log := func(msg string, args ...interface{}) {
		logs.WriteString(fmt.Sprintf(msg, args...) + "\n")
	}

	meta := parcelMeta(t)
	if meta.ServiceType == "java" {
		return logs.String(), fmt.Errorf("use JAVA_UPGRADE to install a staged JDK")
	}
	if err := validateParcelMeta(&meta); err != nil {
		return logs.String(), err
	}
	link := meta.ActiveLink()
	metadataFile := filepath.Join(meta.BaseDir, "active", meta.ServiceType+".active")
	if out, errOut, err := d.exec.RunSudo(ctx, "rm", "-f", "--", link, metadataFile); err != nil {
		return logs.String(), fmt.Errorf("failed to deactivate parcel: %w, out: %s, err: %s", err, out, errOut)
	}

	log("Deactivated %s %s", meta.ServiceType, meta.Version)
	return logs.String(), nil
}

func (d *Deployer) Remove(ctx context.Context, t *api.Task) (string, error) {
	var logs strings.Builder
	log := func(msg string, args ...interface{}) {
		logs.WriteString(fmt.Sprintf(msg, args...) + "\n")
	}

	meta := parcelMeta(t)
	if err := validateParcelMeta(&meta); err != nil {
		return logs.String(), err
	}
	target := meta.InstallDir()
	link := meta.ActiveLink()
	if meta.ServiceType == "java" {
		removeTargets, err := meta.javaRemovePaths()
		if err != nil {
			return logs.String(), err
		}
		args := append([]string{"-f", "--"}, removeTargets...)
		if _, stderr, err := d.exec.RunSudo(ctx, "rm", args...); err != nil {
			return logs.String(), fmt.Errorf("failed to remove staged JDK package: %w: %s", err, stderr)
		}
		return "Removed staged JDK package " + meta.ArtifactID, nil
	}
	archive := filepath.Join(meta.BaseDir, ".downloads", fmt.Sprintf("parcel_%s_%s.tgz", meta.ServiceType, meta.Version))
	linkTarget, _, linkErr := d.exec.RunSudo(ctx, "readlink", "-f", "--", link)
	targetPath, _, targetErr := d.exec.RunSudo(ctx, "readlink", "-f", "--", target)
	if linkErr == nil && targetErr == nil && strings.TrimSpace(linkTarget) == strings.TrimSpace(targetPath) {
		return logs.String(), fmt.Errorf("failed to remove parcel: parcel is active; deactivate before remove")
	}
	if out, errOut, err := d.exec.RunSudo(ctx, "rm", "-rf", "--", target, archive); err != nil {
		return logs.String(), fmt.Errorf("failed to remove parcel: %w, out: %s, err: %s", err, out, errOut)
	}

	log("Removed %s %s from %s", meta.ServiceType, meta.Version, target)
	return logs.String(), nil
}

func (d *Deployer) prepareBaseDirs(ctx context.Context, meta parcelMetadata) error {
	if err := validateParcelMeta(&meta); err != nil {
		return err
	}
	if out, errOut, err := d.exec.RunSudo(ctx, "mkdir", "-p", "--", meta.BaseDir, filepath.Join(meta.BaseDir, ".downloads"), filepath.Join(meta.BaseDir, "active")); err != nil {
		return fmt.Errorf("failed to prepare parcel directories: %w, out: %s, err: %s", err, out, errOut)
	}
	return nil
}

func validateParcelMeta(meta *parcelMetadata) error {
	baseDir, err := taskvalidate.ApprovedPath(strings.TrimSpace(meta.BaseDir))
	if err != nil {
		return fmt.Errorf("invalid parcel_dir: %w", err)
	}
	meta.BaseDir = baseDir
	return nil
}

type parcelMetadata struct {
	ArtifactID    string
	ServiceType   string
	Version       string
	BaseDir       string
	FileName      string
	PackageFormat string
}

func (m parcelMetadata) InstallDir() string {
	return filepath.Join(m.BaseDir, m.ServiceType, m.Version)
}

func (m parcelMetadata) javaRemovePaths() ([]string, error) {
	if strings.TrimSpace(m.FileName) != "" || strings.TrimSpace(m.PackageFormat) != "" {
		spec, err := javaupgrade.ResolveArchiveSpec(m.BaseDir, m.ArtifactID, m.FileName, m.PackageFormat)
		if err != nil {
			return nil, err
		}
		return []string{spec.Path}, nil
	}
	return javaupgrade.LegacyRemovePaths(m.BaseDir, m.ArtifactID)
}

func (m parcelMetadata) ActiveLink() string {
	return filepath.Join(m.BaseDir, "active", m.ServiceType)
}

func parcelMeta(t *api.Task) parcelMetadata {
	return parcelMetadata{
		ArtifactID:    safeSegment(firstNonEmpty(t.Parameters["artifact_id"], t.TaskID)),
		ServiceType:   safeSegment(strings.ToLower(firstNonEmpty(t.Parameters["service_type"], "kafka"))),
		Version:       safeSegment(firstNonEmpty(t.Parameters["version"], "unknown")),
		BaseDir:       firstNonEmpty(t.Parameters["parcel_dir"], defaultParcelDir),
		FileName:      strings.TrimSpace(t.Parameters["file_name"]),
		PackageFormat: strings.TrimSpace(t.Parameters["package_format"]),
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func safeSegment(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}
