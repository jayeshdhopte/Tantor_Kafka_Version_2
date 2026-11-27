package readiness

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"io.translab/tantor-agent/internal/deploy/expansion"
	"io.translab/tantor-agent/internal/deploy/layout"
)

const StagePackageCommand = "STAGE_ADD_NODE_PACKAGE"

var stageArtifactID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
var stageChecksum = regexp.MustCompile(`^[a-f0-9]{64}$`)

type StageRequest struct {
	HostID       string    `json:"hostId"`
	ArtifactID   string    `json:"artifactId"`
	Checksum     string    `json:"checksum"`
	KafkaVersion string    `json:"kafkaVersion"`
	ParcelDir    string    `json:"parcelDir"`
	ExpiresAt    time.Time `json:"expiresAt"`
}

// StagePackage is called only by a distinct operator-requested task. It
// prepares the parcel cache, never the Kafka installation or storage.
func StagePackage(ctx context.Context, raw, hostID string, download func(string, string) (string, error)) error {
	var request StageRequest
	if json.Unmarshal([]byte(raw), &request) != nil || request.HostID != hostID ||
		!stageArtifactID.MatchString(request.ArtifactID) || !stageChecksum.MatchString(request.Checksum) ||
		!versionPattern.MatchString(request.KafkaVersion) || !layout.Approved(request.ParcelDir) ||
		!request.ExpiresAt.After(time.Now()) || download == nil || runtime.GOOS != "linux" {
		return fmt.Errorf("invalid or expired Kafka package staging request")
	}
	ctx, cancel := context.WithDeadline(ctx, request.ExpiresAt)
	defer cancel()
	cacheDirectory := filepath.Join(request.ParcelDir, ".downloads")
	runtimeParent := filepath.Join(request.ParcelDir, "kafka")
	for _, directory := range []string{cacheDirectory, runtimeParent} {
		if err := layout.CheckDirectory(directory); err != nil {
			return err
		}
		if err := layout.CreateRuntimeDirectory(directory); err != nil {
			return err
		}
	}
	cached := filepath.Join(cacheDirectory, "parcel_kafka_"+request.KafkaVersion+".tgz")
	runtimeHome := filepath.Join(runtimeParent, request.KafkaVersion)
	cacheWorkspace, err := os.MkdirTemp(cacheDirectory, ".stage-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(cacheWorkspace)
	archive := filepath.Join(cacheWorkspace, "kafka.tgz")
	downloaded := false
	if info, err := os.Lstat(cached); os.IsNotExist(err) {
		downloaded = true
		if _, err := download(request.ArtifactID, archive); err != nil {
			return fmt.Errorf("fetch approved Kafka package: %w", err)
		}
	} else if err != nil {
		return err
	} else if !info.Mode().IsRegular() {
		return fmt.Errorf("existing Kafka archive is not a regular file")
	} else {
		if err := copyCachedArchive(ctx, cached, archive); err != nil {
			return err
		}
	}
	file, err := os.Open(archive)
	if err != nil {
		return err
	}
	_, verifyErr := expansion.Manifest(ctx, file, request.Checksum, request.KafkaVersion)
	_ = file.Close()
	if verifyErr != nil {
		return fmt.Errorf("Kafka package identity check failed: %w", verifyErr)
	}
	if _, err := os.Lstat(runtimeHome); os.IsNotExist(err) {
		if err := stageRuntime(ctx, archive, runtimeParent, runtimeHome); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if err := verifyInstalledArchive(ctx, archive, runtimeHome); err != nil {
		return fmt.Errorf("existing cached Kafka runtime differs from the approved package: %w", err)
	}
	if downloaded {
		if err := os.Chmod(archive, 0644); err != nil {
			return err
		}
		if err := os.Link(archive, cached); err != nil {
			// Another request may have published an identical archive.
			info, statErr := os.Lstat(cached)
			if statErr != nil || !info.Mode().IsRegular() {
				return fmt.Errorf("cannot publish approved archive: %w", err)
			}
			sha, hashErr := hashArchive(ctx, cached)
			if hashErr != nil || !strings.EqualFold(sha, request.Checksum) {
				return fmt.Errorf("existing archive differs from the approved package")
			}
		}
	}
	return nil
}

func stageRuntime(ctx context.Context, archive, parent, destination string) error {
	workspace, err := os.MkdirTemp(parent, ".stage-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(workspace)
	extracted := filepath.Join(workspace, "runtime")
	if err := os.Mkdir(extracted, 0755); err != nil {
		return err
	}
	// Manifest rejects escaping paths, links, special files and oversized archives
	// before this private extraction. Ignore inherited GNU tar options.
	command := exec.CommandContext(ctx, "tar", "-xzf", archive, "-C", extracted,
		"--strip-components=1", "--no-same-owner", "--no-same-permissions")
	command.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin"}
	if err := command.Run(); err != nil {
		return fmt.Errorf("cannot extract approved Kafka package: %w", err)
	}
	if err := filepath.WalkDir(extracted, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("unexpected file in staged Kafka package")
		}
		mode := os.FileMode(0644)
		if info.IsDir() || info.Mode().Perm()&0111 != 0 {
			mode = 0755
		}
		return os.Chmod(path, mode)
	}); err != nil {
		return err
	}
	if err := verifyInstalledArchive(ctx, archive, extracted); err != nil {
		return err
	}
	if _, err := os.Lstat(destination); err == nil {
		return nil // Verify the winner in the caller.
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(extracted, destination); err != nil {
		if _, inspectErr := os.Lstat(destination); inspectErr == nil {
			return nil
		}
		return err
	}
	return nil
}

// Copy an already staged archive into private workspace before validating and extracting it.
func copyCachedArchive(ctx context.Context, cache, destination string) error {
	in, err := os.Open(cache)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 1<<30 {
		return fmt.Errorf("existing Kafka archive is not a bounded regular file")
	}
	out, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	buffer := make([]byte, 1024*1024)
	for remaining := info.Size(); remaining > 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		read := int64(len(buffer))
		if read > remaining {
			read = remaining
		}
		n, err := io.ReadFull(in, buffer[:read])
		if err != nil {
			return err
		}
		if _, err := out.Write(buffer[:n]); err != nil {
			return err
		}
		remaining -= int64(n)
	}
	return out.Close()
}
