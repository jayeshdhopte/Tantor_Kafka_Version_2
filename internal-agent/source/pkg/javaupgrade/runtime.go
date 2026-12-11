package javaupgrade

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	goruntime "runtime"
	"strings"
	"time"
)

type runtimeOverride struct {
	path        string
	original    []byte
	existed     bool
	envOriginal []byte
	envExisted  bool
	metadata    *javaFileMetadata
	envMetadata *javaFileMetadata
}

var runtimeUnitRoot = "/etc/systemd/system"

// Capture only legacy Tantor-generated overrides for removal and rollback.
// Current upgrades update supported existing service assignments in place.
func captureRuntimeOverrides(services []ServiceTarget, runners ...javaRunner) ([]runtimeOverride, error) {
	var run javaRunner
	if len(runners) > 0 {
		run = runners[0]
	}
	return captureRuntimeOverridesContext(context.Background(), run, services)
}

func captureRuntimeOverridesContext(ctx context.Context, run javaRunner, services []ServiceTarget) ([]runtimeOverride, error) {
	var saved []runtimeOverride
	for _, s := range services {
		p := filepath.Join(runtimeUnitRoot, s.Name+".d", "zzzz-tantor-java-upgrade.conf")
		entry := runtimeOverride{path: p}
		var err error
		entry.original, entry.metadata, err = captureJavaFile(ctx, run, p)
		if err != nil {
			return nil, err
		}
		entry.existed = entry.metadata != nil
		entry.envOriginal, entry.envMetadata, err = captureJavaFile(ctx, run, p+".env")
		if err != nil {
			return nil, err
		}
		entry.envExisted = entry.envMetadata != nil
		saved = append(saved, entry)
	}
	return saved, nil
}

func writeRuntimeFile(ctx context.Context, run func(context.Context, string, ...string) (string, error), path string, data []byte) error {
	return writeJavaFile(ctx, run, path, data, "0644")
}

func writeJavaFile(ctx context.Context, run func(context.Context, string, ...string) (string, error), path string, data []byte, mode string) error {
	return writeJavaFileWithOwner(ctx, run, path, data, mode, "", "")
}

func writeJavaFileWithOwner(ctx context.Context, run func(context.Context, string, ...string) (string, error), path string, data []byte, mode, uid, gid string) error {
	temp, err := os.CreateTemp("", "tantor-java-runtime-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err = temp.Write(data); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	if _, err = run(ctx, "mkdir", "-p", "--", filepath.Dir(path)); err != nil {
		return err
	}
	args := []string{"-m", mode}
	if uid != "" {
		args = append(args, "-o", uid, "-g", gid)
	}
	args = append(args, "--", temp.Name(), path)
	_, err = run(ctx, "install", args...)
	return err
}

func applyRuntimeOverrides(ctx context.Context, run func(context.Context, string, ...string) (string, error), saved []runtimeOverride, jdk string) error {
	for _, entry := range saved {
		envPath := entry.path + ".env"
		if err := writeRuntimeFile(ctx, run, envPath, []byte("JAVA_HOME="+jdk+"\nJRE_HOME="+jdk+"\n")); err != nil {
			return err
		}
		data := []byte("[Service]\nEnvironmentFile=" + envPath + "\n")
		if err := writeRuntimeFile(ctx, run, entry.path, data); err != nil {
			return err
		}
	}
	_, err := run(ctx, "systemctl", "daemon-reload")
	return err
}

func verifyKafkaOverrides(ctx context.Context, run javaRunner, saved []runtimeOverride, jdk string) error {
	for _, entry := range saved {
		for path, expected := range map[string]string{
			entry.path:          "[Service]\nEnvironmentFile=" + entry.path + ".env\n",
			entry.path + ".env": "JAVA_HOME=" + jdk + "\nJRE_HOME=" + jdk + "\n",
		} {
			data, meta, err := captureJavaFile(ctx, run, path)
			if err != nil || meta == nil || string(data) != expected {
				return fmt.Errorf("selected Kafka Java override verification failed: %s (%v)", path, err)
			}
		}
	}
	return nil
}

func restoreRuntimeOverrides(ctx context.Context, run func(context.Context, string, ...string) (string, error), saved []runtimeOverride) error {
	var failures []error
	for _, entry := range saved {
		for _, file := range []struct {
			path     string
			data     []byte
			existed  bool
			metadata *javaFileMetadata
		}{{entry.path, entry.original, entry.existed, entry.metadata}, {entry.path + ".env", entry.envOriginal, entry.envExisted, entry.envMetadata}} {
			if file.existed {
				if err := writeCapturedJavaFile(ctx, run, file.path, file.data, file.metadata); err != nil {
					failures = append(failures, fmt.Errorf("restore %s: %w", file.path, err))
				}
			} else if _, err := run(ctx, "rm", "-f", "--", file.path); err != nil {
				failures = append(failures, fmt.Errorf("remove upgrade override %s: %w", file.path, err))
			}
		}
	}
	_, err := run(ctx, "systemctl", "daemon-reload")
	if err != nil {
		failures = append(failures, fmt.Errorf("reload restored Kafka units: %w", err))
	}
	return errors.Join(failures...)
}

var runtimeProperty = regexp.MustCompile(`(?m)^\s*(java\.(?:version|vendor|runtime\.name)) = ([^\r\n]+)`)

// InstalledRuntime reports system Java, not a PATH-selected or running Kafka
// JVM. Linux upgrades manage /usr/bin/java; a pinned agent PATH must not mask it.
func InstalledRuntime(ctx context.Context, run func(context.Context, string, ...string) (string, string, error)) string {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	binary := "java"
	if goruntime.GOOS == "linux" {
		binary = "/usr/bin/java"
	}
	stdout, stderr, err := run(ctx, binary, "-XshowSettings:properties", "-version")
	if err != nil {
		return "Unknown/Not Installed"
	}

	properties := make(map[string]string)
	for _, match := range runtimeProperty.FindAllStringSubmatch(stdout+"\n"+stderr, -1) {
		properties[match[1]] = strings.TrimSpace(match[2])
	}
	version := properties["java.version"]
	if version == "" {
		return "Unknown"
	}

	vendor := properties["java.vendor"]
	runtime := properties["java.runtime.name"]
	switch {
	case strings.Contains(runtime, "OpenJDK"):
		runtime = "OpenJDK"
	case vendor == "Oracle Corporation" && strings.HasPrefix(runtime, "Java(TM)"):
		runtime = "Oracle JDK"
		vendor = ""
	}
	if runtime == "" {
		runtime, vendor = vendor, ""
	}
	if runtime == "" {
		return version
	}
	if vendor != "" {
		runtime += " (" + vendor + ")"
	}
	return version + " · " + runtime
}
