package javaupgrade

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

func verifyConfigurationUnchanged(ctx context.Context, run javaRunner, profile javaProfile, files []serviceJavaFile) error {
	if e := verifyCapturedJavaFile(ctx, run, profile.path, profile.original, profile.metadata); e != nil {
		return e
	}
	for _, f := range files {
		if e := verifyCapturedJavaFile(ctx, run, f.path, f.before, f.metadata); e != nil {
			return e
		}
	}
	return nil
}

// Discover the real original installation without modifying it. New JDKs
// are installed separately alongside this home, including when it is an alias.
func discoverJavaHome(defaultBinary string, profile javaProfile) (string, error) {
	home := filepath.Dir(filepath.Dir(defaultBinary))
	if profile.home != "" {
		home = profile.home
	}
	real, err := filepath.EvalSymlinks(home)
	if err != nil {
		return "", fmt.Errorf("resolve existing Java home %s: %w", home, err)
	}
	if !filepath.IsAbs(real) || !regexp.MustCompile(`^/[A-Za-z0-9_./+\-]+$`).MatchString(real) || len(strings.Split(strings.Trim(real, "/"), "/")) < 2 {
		return "", fmt.Errorf("unsafe Java installation directory: %s", real)
	}
	for _, file := range []string{"release", "bin/java"} {
		info, e := os.Stat(filepath.Join(real, file))
		if e != nil || !info.Mode().IsRegular() {
			return "", fmt.Errorf("existing Java home is not a standalone JDK: %s", real)
		}
	}
	return real, nil
}

type serviceJavaFile struct {
	path          string
	before, after []byte
	metadata      *javaFileMetadata
}

var serviceUnitRoots = []string{"/etc/systemd/system/", "/usr/lib/systemd/system/", "/lib/systemd/system/"}

// A previous agent may have moved the system command/profile onto a generated
// path. Prefer the original unit's existing JDK instead of perpetuating it.
func originalInstallationProfile(ctx context.Context, run func(context.Context, string, ...string) (string, error), services []ServiceTarget, profile javaProfile, defaultBinary string) (javaProfile, error) {
	candidate := defaultBinary
	if profile.home != "" {
		candidate = profile.home
	}
	if !strings.Contains(candidate, "/.tantor-java-") {
		return profile, nil
	}
	homes := map[string]bool{}
	assignment := regexp.MustCompile(`(?:^|[\s"'])JAVA_HOME=([^\s"']+)`)
	for _, s := range services {
		var fragments []string
		for _, property := range []string{"FragmentPath", "DropInPaths"} {
			paths, e := run(ctx, "systemctl", "show", "--property="+property, "--value", "--", s.Name)
			if e != nil {
				return profile, e
			}
			if property == "FragmentPath" && strings.TrimSpace(paths) == "" {
				return profile, fmt.Errorf("cannot locate existing unit for %s", s.Name)
			}
			for _, path := range strings.Fields(paths) {
				if filepath.Base(path) == "zzzz-tantor-java-upgrade.conf" {
					continue
				}

				allowed := false
				for _, root := range serviceUnitRoots {
					allowed = allowed || strings.HasPrefix(path, root)
				}
				if !allowed {
					return profile, fmt.Errorf("cannot inspect original service installation: %s", path)
				}
				data, metadata, e := captureJavaFile(ctx, run, path)
				if e != nil {
					return profile, e
				}
				if metadata == nil {
					return profile, fmt.Errorf("service configuration missing: %s", path)
				}
				fragments = append(fragments, string(data))
				section := ""
				for _, line := range strings.Split(string(data), "\n") {
					line = strings.TrimSpace(line)
					if strings.HasPrefix(line, "[") {
						section = line
					}
					if section != "[Service]" || !strings.HasPrefix(line, "Environment=") {
						continue
					}
					for _, m := range assignment.FindAllStringSubmatch(strings.TrimPrefix(line, "Environment="), -1) {
						if strings.Contains(m[1], "/.tantor-java-") {
							continue
						}
						real, e := filepath.EvalSymlinks(m[1])
						if e != nil {
							return profile, fmt.Errorf("original configured JAVA_HOME unavailable: %s", m[1])
						}
						homes[real] = true
					}
				}
			}
		}
		for _, envPath := range serviceEnvironmentFiles(strings.Join(fragments, "\n")) {
			optional := strings.HasPrefix(envPath, "-")
			envPath = strings.TrimPrefix(envPath, "-")
			if !filepath.IsAbs(envPath) || filepath.Clean(envPath) != envPath || strings.ContainsAny(envPath, "%$*?[]\\\"' \t") {
				return profile, fmt.Errorf("original EnvironmentFile path requires review")
			}
			data, meta, e := captureJavaFile(ctx, run, envPath)
			if e != nil {
				return profile, e
			}
			if meta == nil {
				if optional {
					continue
				}
				return profile, fmt.Errorf("original EnvironmentFile missing: %s", envPath)
			}
			for _, line := range strings.Split(string(data), "\n") {
				m := literalJavaAssignment.FindStringSubmatch(line)
				if m == nil || m[2] != "JAVA_HOME" {
					continue
				}
				home, _, e := environmentValue(m[3])
				if e != nil || !filepath.IsAbs(home) || strings.Contains(home, "$") {
					return profile, fmt.Errorf("original JAVA_HOME in EnvironmentFile requires review")
				}
				if strings.Contains(home, "/.tantor-java-") {
					continue
				}
				real, e := filepath.EvalSymlinks(home)
				if e != nil {
					return profile, fmt.Errorf("original configured JAVA_HOME unavailable: %s", home)
				}
				homes[real] = true
			}
		}
	}
	if len(homes) != 1 {
		return profile, fmt.Errorf("legacy generated Java path requires one verified original JAVA_HOME; found %d candidates", len(homes))
	}
	for home := range homes {
		profile.home = home
	}
	return profile, nil
}

// Edit the existing Environment assignments, preserving every other unit
// setting. Literal EnvironmentFiles are captured; dynamic layouts fail closed.
func planServiceJava(ctx context.Context, run func(context.Context, string, ...string) (string, error), services []ServiceTarget, home string) ([]serviceJavaFile, error) {
	var result []serviceJavaFile
	seen := map[string]bool{}
	for _, service := range services {
		var fragments []string
		for _, property := range []string{"FragmentPath", "DropInPaths"} {
			paths, err := run(ctx, "systemctl", "show", "--property="+property, "--value", "--", service.Name)
			if err != nil {
				return nil, err
			}
			if property == "FragmentPath" && paths == "" {
				return nil, fmt.Errorf("cannot locate existing unit for %s", service.Name)
			}
			for _, path := range strings.Fields(paths) {
				if filepath.Base(path) == "zzzz-tantor-java-upgrade.conf" {
					continue
				}
				allowed := false
				for _, root := range serviceUnitRoots {
					allowed = allowed || strings.HasPrefix(path, root)
				}
				if !allowed {
					return nil, fmt.Errorf("unsupported service configuration path: %s", path)
				}
				data, metadata, e := captureJavaFile(ctx, run, path)
				if e != nil {
					return nil, e
				}
				if metadata == nil {
					return nil, fmt.Errorf("service configuration missing: %s", path)
				}
				fragments = append(fragments, string(data))
				if seen[path] {
					continue
				}
				seen[path] = true
				updated, e := rewriteServiceJava(string(data), home)
				if e != nil {
					return nil, fmt.Errorf("%s: %w", path, e)
				}
				if updated != string(data) {
					result = append(result, serviceJavaFile{path, data, []byte(updated), metadata})
				}
			}
		}
		for _, envPath := range serviceEnvironmentFiles(strings.Join(fragments, "\n")) {
			optional := strings.HasPrefix(envPath, "-")
			envPath = strings.TrimPrefix(envPath, "-")
			if !filepath.IsAbs(envPath) || filepath.Clean(envPath) != envPath || strings.ContainsAny(envPath, "%$*?[]\\\"' \t") {
				return nil, fmt.Errorf("dynamic or unsupported service EnvironmentFile requires review: %s", envPath)
			}
			if seen[envPath] {
				continue
			}
			seen[envPath] = true
			envData, envMeta, e := captureJavaFile(ctx, run, envPath)
			if e != nil {
				return nil, e
			}
			if envMeta == nil {
				if optional {
					continue
				}
				return nil, fmt.Errorf("required service EnvironmentFile missing: %s", envPath)
			}
			envAfter, e := rewriteLiteralEnvironmentFile(string(envData), home)
			if e != nil {
				return nil, fmt.Errorf("%s: %w", envPath, e)
			}
			if envAfter != string(envData) {
				result = append(result, serviceJavaFile{envPath, envData, []byte(envAfter), envMeta})
			}
		}
	}
	return result, nil
}

func rewriteServiceJava(data, home string) (string, error) {
	env := regexp.MustCompile(`(^|[\s"'])(JAVA_HOME|JRE_HOME|PATH)=(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s"'\r\n]+)`)
	lines := strings.Split(data, "\n")
	section := ""
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") {
			section = trimmed
		}
		if section != "[Service]" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";") {
			continue
		}
		if strings.HasSuffix(trimmed, `\`) {
			return "", fmt.Errorf("continued service directives require manual review")
		}
		if strings.HasPrefix(trimmed, "ExecStart=") && strings.Contains(trimmed, "/bin/java") {
			return "", fmt.Errorf("explicit Java ExecStart requires review before upgrade")
		}
		if strings.HasPrefix(trimmed, "Environment=") {
			// Match assignments within the directive's value so an unquoted
			// first JAVA_HOME is recognized without rewriting unrelated variables.
			prefix, value, _ := strings.Cut(line, "=")
			var rewriteErr error
			lines[i] = prefix + "=" + env.ReplaceAllStringFunc(value, func(s string) string {
				pair := strings.SplitN(s, "=", 2)
				if strings.HasSuffix(pair[0], "PATH") {
					old, quote, e := environmentValue(pair[1])
					if e != nil {
						rewriteErr = e
						return s
					}
					if strings.Contains(old, "$") {
						rewriteErr = fmt.Errorf("systemd Environment PATH does not expand shell variables; review required")
						return s
					}
					updated, e := alignJavaPath(old, home)
					if e != nil {
						rewriteErr = e
						return s
					}
					return pair[0] + "=" + quote + updated + quote
				}
				return pair[0] + "=" + home
			})
			if rewriteErr != nil {
				return "", rewriteErr
			}
		}
	}
	return strings.Join(lines, "\n"), nil
}

// systemd resets EnvironmentFile= with an empty directive. Evaluate that reset
// across ordered fragments; optional missing files are allowed, dynamic paths aren't.
func serviceEnvironmentFiles(data string) []string {
	var paths []string
	section := ""
	for _, line := range strings.Split(data, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "[") {
			section = line
		}
		if section != "[Service]" || !strings.HasPrefix(line, "EnvironmentFile=") {
			continue
		}
		value := strings.TrimSpace(strings.TrimPrefix(line, "EnvironmentFile="))
		if value == "" {
			paths = nil
		} else {
			paths = append(paths, strings.Trim(value, "\""))
		}
	}
	return paths
}

func applyServiceJava(ctx context.Context, run func(context.Context, string, ...string) (string, error), files []serviceJavaFile, restore bool) error {
	var failures []string
	for _, file := range files {
		data := file.after
		if restore {
			data = file.before
		}
		if e := writeCapturedJavaFile(ctx, run, file.path, data, file.metadata); e != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", file.path, e))
			if !restore {
				break
			}
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("service Java configuration: %s", strings.Join(failures, "; "))
	}
	return nil
}

func verifySystemJava(ctx context.Context, executor Executor, run func(context.Context, string, ...string) (string, error), home, version string) error {
	binary := filepath.Join(home, "bin", "java")
	resolved, e := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
	if e != nil || resolved != binary {
		return fmt.Errorf("system Java path mismatch: got %q expected %s (%v)", resolved, binary, e)
	}
	out, stderr, e := executor.Run(ctx, binary, "--version")
	match := javaReportPattern.FindStringSubmatch(strings.TrimSpace(out + "\n" + stderr))
	if e != nil || len(match) != 2 || match[1] != version {
		return fmt.Errorf("system Java version mismatch: expected %s, got %q (%v)", version, out+stderr, e)
	}
	login, e := run(ctx, "bash", "-lc", `readlink -f -- "$(command -v java)"; printf '%s\n' "$JAVA_HOME"; java --version`)
	lines := strings.Split(login, "\n")
	if e != nil || len(lines) < 3 {
		return fmt.Errorf("fresh-login Java verification failed: %v; %s", e, login)
	}
	// Resolve JAVA_HOME aliases; the visible path may legitimately be a symlink.
	loginHome, e := run(ctx, "readlink", "-f", "--", strings.TrimSpace(lines[1]))
	match = javaReportPattern.FindStringSubmatch(strings.TrimSpace(strings.Join(lines[2:], "\n")))
	if e != nil || strings.TrimSpace(lines[0]) != binary || loginHome != home || len(match) != 2 || match[1] != version {
		return fmt.Errorf("fresh-login PATH/JAVA_HOME do not select target Java %s at %s: %s", version, home, login)
	}
	return nil
}

func verifyJavaVersion(ctx context.Context, executor Executor, binary, version string) error {
	out, stderr, e := executor.Run(ctx, binary, "--version")
	match := javaReportPattern.FindStringSubmatch(strings.TrimSpace(out + "\n" + stderr))
	if e != nil || len(match) != 2 || match[1] != version {
		return fmt.Errorf("Java version verification failed at %s: expected %s, got %q (%v)", binary, version, out+stderr, e)
	}
	return nil
}
