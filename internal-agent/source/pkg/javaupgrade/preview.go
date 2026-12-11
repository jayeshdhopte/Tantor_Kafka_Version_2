package javaupgrade

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"io.translab/tantor-agent/pkg/api"
)

type PreviewService struct {
	Name        string `json:"name"`
	State       string `json:"state"`
	JavaPath    string `json:"javaPath"`
	JavaVersion string `json:"javaVersion"`
}
type UpgradePreview struct {
	Mode           UpgradeMode      `json:"mode"`
	Reason         string           `json:"reason"`
	Fingerprint    string           `json:"fingerprint"`
	TargetVersion  string           `json:"targetVersion"`
	PlannedChanges []string         `json:"plannedChanges"`
	ServiceImpact  []PreviewService `json:"serviceImpact"`
}

func buildUpgradePreview(ctx context.Context, run javaRunner, task *api.Task, decision ModeDecision, services, active []ServiceTarget, binaries, versions map[string]string) (UpgradePreview, error) {
	preview := UpgradePreview{Mode: decision.Mode, Reason: decision.Reason, TargetVersion: task.Parameters["target_version"]}
	units := map[string]string{}
	for _, service := range services {
		unit, err := run(ctx, "systemctl", "cat", "--", service.Name)
		if err != nil {
			return preview, err
		}
		units[service.Name] = unit
		state := "Remains stopped; running JVM validation deferred until approved start"
		for _, running := range active {
			if running.Name == service.Name {
				state = "Will stop and restart; verify target JVM and Kafka health"
			}
		}
		preview.ServiceImpact = append(preview.ServiceImpact, PreviewService{service.Name, state, binaries[service.Name], versions[service.Name]})
	}
	link, err := run(ctx, "readlink", "--", "/usr/bin/java")
	if err != nil {
		return preview, fmt.Errorf("cannot snapshot system Java: %w", err)
	}
	real, err := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
	if err != nil {
		return preview, err
	}
	profile, profileMeta, err := captureJavaFile(ctx, run, javaProfilePath)
	if err != nil {
		return preview, err
	}
	overrides, err := captureRuntimeOverridesContext(ctx, run, services)
	if err != nil {
		return preview, err
	}
	configuration := map[string]any{"profile": profile, "profileMetadata": profileMeta}
	var rpmPlan *rpmTransaction
	packageSpec, specErr := ResolveArchiveSpec(task.Parameters["parcel_dir"], task.Parameters["artifact_id"], task.Parameters["file_name"], task.Parameters["package_format"])
	if specErr != nil {
		return preview, specErr
	}
	if packageSpec.Format == PackageFormatRPM {
		spec, e := ResolveArchiveSpec(task.Parameters["parcel_dir"], task.Parameters["artifact_id"], task.Parameters["file_name"], task.Parameters["package_format"])
		if e != nil {
			return preview, e
		}
		rpmPlan, e = assessRPMTransaction(ctx, run, spec.Path, preview.TargetVersion, task.Checksum, filepath.Dir(filepath.Dir(real)))
		if e != nil {
			return preview, fmt.Errorf("RPM preview preflight: %w", e)
		}
		configuration["rpmTransaction"] = rpmPlan
	}

	globals, err := systemEnvironmentSnapshots(ctx, run)
	if err != nil {
		return preview, err
	}
	for _, f := range globals {
		configuration[f.path] = f.before
		configuration[f.path+":meta"] = f.metadata
	}
	// EnvironmentFile contents do not appear in systemctl cat. Bind them too,
	// including missing optional files, so a later edit requires a new preview.
	for _, unit := range units {
		for _, path := range serviceEnvironmentFiles(unit) {
			path = strings.TrimPrefix(path, "-")
			if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "%$*?[]\\\"' \t") {
				return preview, fmt.Errorf("unsupported service EnvironmentFile requires review: %s", path)
			}
			data, meta, e := captureJavaFile(ctx, run, path)
			if e != nil {
				return preview, e
			}
			configuration[path], configuration[path+":meta"] = data, meta
		}
	}
	if decision.Mode == SystemLevelMode {
		a, e := captureJavaAlternatives(ctx, run, link, real)
		if e != nil {
			return preview, e
		}
		a, e = prepareSystemAlternatives(ctx, run, link, real, a)
		if e != nil {
			return preview, e
		}
		configuration["alternatives"] = a
		parsedProfile, e := captureJavaProfileContext(ctx, run, javaProfilePath)
		if e != nil {
			return preview, e
		}
		installation, e := originalInstallationProfile(ctx, run, services, parsedProfile, real)
		if e != nil {
			return preview, e
		}
		home, e := discoverJavaHome(real, installation)
		if e != nil {
			return preview, e
		}
		if !javaChecksumPattern.MatchString(task.Checksum) {
			return preview, fmt.Errorf("preview requires a valid target checksum")
		}
		target := filepath.Join(filepath.Dir(home), "jdk-"+preview.TargetVersion+"-"+strings.ToLower(task.Checksum[:12]))
		if rpmPlan != nil {
			target = rpmPlan.Info.JDKHome
		}
		plan, e := planJavaConfiguration(ctx, run, services, target)
		if e != nil {
			return preview, fmt.Errorf("Java environment preview: %w", e)
		}
		configuration["environmentPlan"] = plan
		for _, f := range plan {
			// Include the bytes explicitly: serviceJavaFile has private fields.
			configuration["planned:"+f.path] = f.after
		}
	}
	for _, entry := range overrides {
		configuration[entry.path] = entry.original
		configuration[entry.path+".env"] = entry.envOriginal
		configuration[entry.path+":meta"] = entry.metadata
		configuration[entry.path+".env:meta"] = entry.envMetadata
	}
	configBytes, err := json.Marshal(configuration)
	if err != nil {
		return preview, err
	}
	systemChecksum, err := run(ctx, "sha256sum", "--", "/usr/bin/java")
	if err != nil {
		return preview, fmt.Errorf("cannot snapshot system Java binary: %w", err)
	}
	configBytes = append(configBytes, []byte(systemChecksum)...)
	data, err := json.Marshal(struct {
		Mode                                            UpgradeMode
		Reason, Artifact, Checksum, Version, Link, Real string
		FileName, PackageFormat                         string
		Units, Binaries, Versions                       map[string]string
		Services                                        []PreviewService
	}{decision.Mode, decision.Reason, task.Parameters["artifact_id"], task.Checksum, preview.TargetVersion, link, real, task.Parameters["file_name"], task.Parameters["package_format"], units, binaries, versions, preview.ServiceImpact})
	if err != nil {
		return preview, err
	}
	preview.Fingerprint = fmt.Sprintf("%x", sha256.Sum256(append(data, configBytes...)))
	preview.PlannedChanges = []string{"Validate the distributed JDK checksum, compatibility and executable version", "Install the target JDK in a separate version-specific directory; preserve the previous JDK", "Restart only previously active selected Kafka services; verify actual JVM and Kafka health", "Restore original configuration and service state if execution fails"}
	if decision.Mode == KafkaOnlyMode {
		preview.PlannedChanges = append(preview.PlannedChanges, "Pin only selected Kafka units using unit-local configuration; preserve system Java, alternatives and login profile")
	} else {
		preview.PlannedChanges = append(preview.PlannedChanges, "Switch system Java selection and login environment; align supported existing Kafka Java settings")
	}
	if rpmPlan != nil {
		preview.PlannedChanges = append(preview.PlannedChanges, "Install the signed local RPM in parallel with scripts/triggers and repositories disabled; remove only this target RPM on rollback")
	}
	return preview, nil
}

func verifyPreviewFingerprint(preview UpgradePreview, expected string) error {
	if expected != "" && (!javaChecksumPattern.MatchString(expected) || !strings.EqualFold(expected, preview.Fingerprint)) {
		return fmt.Errorf("Java upgrade preview is stale; host/runtime/service configuration changed; refresh preview and confirm again")
	}
	return nil
}
