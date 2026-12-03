//go:build linux

package layout

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"io.translab/tantor-agent/internal/executor"
)

var javaVersion = regexp.MustCompile(`(?m)^(?:openjdk|java) version "([0-9]+)`)
var jdkDirectory = regexp.MustCompile(`(?i)^(?:jdk|java|temurin|openjdk|zulu|corretto)[-_.]?[0-9][a-z0-9._-]*$`)

type JavaRuntime struct {
	Home  string `json:"javaHome"`
	Major int    `json:"major"`
}

// ResolveJava uses the configured JDK first. Discovery is used when the
// configured executable is missing, and is bounded to known JDK directories.
func ResolveJava(ctx context.Context, exec executor.Executor, home, user string, majors []int) (JavaRuntime, error) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	if home != "" {
		runtime, err := ValidateJava(ctx, exec, home, user, majors)
		if !os.IsNotExist(err) {
			return runtime, err
		}
	}
	candidates := []string{"/opt/java", "/usr/lib/jvm/java-17-openjdk", "/usr/lib/jvm/java-21-openjdk"}
	for _, parent := range []string{"/usr/lib/jvm", "/usr/java", "/opt/jdks", "/opt/java", "/opt"} {
		entries, err := os.ReadDir(parent)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if jdkDirectory.MatchString(entry.Name()) && len(candidates) < 64 {
				candidates = append(candidates, filepath.Join(parent, entry.Name()))
			}
		}
	}
	seen := map[string]bool{}
	for _, candidate := range candidates {
		resolved, err := filepath.EvalSymlinks(candidate)
		if err != nil || seen[resolved] {
			continue
		}
		seen[resolved] = true
		runtime, err := ValidateJava(ctx, exec, resolved, user, majors)
		if err == nil {
			return runtime, nil
		}
		if ctx.Err() != nil {
			return JavaRuntime{}, ctx.Err()
		}
	}
	return JavaRuntime{}, fmt.Errorf("configured Java home %q is missing and no approved Java %v is executable by %s", home, majors, user)
}

func ValidateJava(ctx context.Context, exec executor.Executor, home, user string, majors []int) (JavaRuntime, error) {
	if !ApprovedJavaHome(home) || user == "" {
		return JavaRuntime{}, fmt.Errorf("approved Java home and runtime user are required")
	}
	executable, err := filepath.EvalSymlinks(filepath.Join(home, "bin", "java"))
	if err != nil {
		return JavaRuntime{}, err
	}
	resolvedHome := filepath.Dir(filepath.Dir(executable))
	if !ApprovedJavaHome(resolvedHome) || !strings.HasSuffix(executable, "/bin/java") {
		return JavaRuntime{}, fmt.Errorf("Java executable resolved outside approved JDK paths")
	}
	for path := executable; ; path = filepath.Dir(path) {
		info, err := os.Lstat(path)
		if err != nil {
			return JavaRuntime{}, err
		}
		if info.Sys().(*syscall.Stat_t).Uid != 0 || info.Mode().Perm()&0022 != 0 ||
			(path == executable && (!info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0)) ||
			(path != executable && !info.IsDir()) {
			return JavaRuntime{}, fmt.Errorf("Java executable requires a root-owned, non-writable JDK path")
		}
		if path == "/" {
			break
		}
	}
	bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, detail, err := exec.Run(bounded, "runuser", "-u", user, "--", "env", "-i", "PATH=/usr/bin:/bin", executable, "-version")
	if err != nil {
		return JavaRuntime{}, fmt.Errorf("cannot execute Java at %s as %s: %w", executable, user, err)
	}
	match := javaVersion.FindStringSubmatch(out + "\n" + detail)
	if len(match) != 2 {
		return JavaRuntime{}, fmt.Errorf("Java version unavailable at %s", executable)
	}
	major, _ := strconv.Atoi(match[1])
	if !slices.Contains(majors, major) {
		return JavaRuntime{}, fmt.Errorf("Java %d at %s is outside approved majors %v", major, executable, majors)
	}
	return JavaRuntime{Home: resolvedHome, Major: major}, nil
}
