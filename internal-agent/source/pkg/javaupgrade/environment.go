package javaupgrade

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Only literal environment assignments are rewritten. Shell programs are never
// executed to discover configuration or rewritten by guessing their meaning.
var literalJavaAssignment = regexp.MustCompile(`^(\s*(?:export\s+)?)(JAVA_HOME|JRE_HOME|PATH)=(.*)$`)
var literalEnvironmentValue = regexp.MustCompile(`^[A-Za-z0-9_./+:${}\-]*$`)

func environmentValue(raw string) (string, string, error) {
	raw = strings.TrimSpace(raw)
	quote := ""
	if len(raw) >= 2 && (raw[0] == '\'' || raw[0] == '"') && raw[len(raw)-1] == raw[0] {
		quote, raw = raw[:1], raw[1:len(raw)-1]
	}
	if !literalEnvironmentValue.MatchString(raw) {
		return "", "", fmt.Errorf("non-literal Java environment assignment requires review")
	}
	return raw, quote, nil
}

// Replace only a PATH component proven to be a standalone JDK's bin directory.
// System directories, unrelated tools and ordering are preserved.
func alignJavaPath(value, home string) (string, error) {
	parts := strings.Split(value, ":")
	for i, part := range parts {
		if strings.Contains(part, "$") {
			if part == "$JAVA_HOME/bin" || part == "${JAVA_HOME}/bin" || part == "$PATH" || part == "${PATH}" {
				continue
			}
			return "", fmt.Errorf("dynamic PATH component requires review: %s", part)
		}
		if !filepath.IsAbs(part) || filepath.Base(part) != "bin" {
			continue
		}
		root := filepath.Dir(part)
		if root == "/" || root == "/usr" || root == "/usr/local" {
			continue
		}
		java, je := os.Stat(filepath.Join(part, "java"))
		release, re := os.Stat(filepath.Join(root, "release"))
		if je == nil && re == nil && java.Mode().IsRegular() && release.Mode().IsRegular() {
			parts[i] = filepath.Join(home, "bin")
		}
	}
	return strings.Join(parts, ":"), nil
}

func rewriteJavaEnvironment(data, home string) (string, error) {
	if regexp.MustCompile(`(?m)^\s*(?:if\b|elif\b|for\b|while\b|case\b|function\b|[A-Za-z_][A-Za-z0-9_]*\s*\(\))`).MatchString(data) && (strings.Contains(data, "JAVA_HOME") || strings.Contains(data, "JRE_HOME") || hasLiteralJDKPath(data)) {
		return "", fmt.Errorf("Java environment in a shell program requires explicit review")
	}
	lines := strings.Split(data, "\n")
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";") {
			continue
		}
		m := literalJavaAssignment.FindStringSubmatch(line)
		if m == nil {
			if strings.Contains(line, "JAVA_HOME=") || strings.Contains(line, "JRE_HOME=") {
				return "", fmt.Errorf("conditional or custom Java assignment requires review")
			}
			continue
		}
		value, quote, err := environmentValue(m[3])
		if err != nil {
			return "", err
		}
		if m[2] == "PATH" {
			value, err = alignJavaPath(value, home)
		} else {
			if !filepath.IsAbs(value) || strings.Contains(value, "$") {
				return "", fmt.Errorf("dynamic Java home requires review")
			}
			value = home
		}
		if err != nil {
			return "", err
		}
		lines[i] = m[1] + m[2] + "=" + quote + value + quote
	}
	return strings.Join(lines, "\n"), nil
}

func rewriteLiteralEnvironmentFile(data, home string) (string, error) {
	for _, line := range strings.Split(data, "\n") {
		m := literalJavaAssignment.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		// systemd EnvironmentFile and /etc/environment aren't shell scripts.
		// Leaving shell syntax here would misrepresent the effective setting.
		if strings.Contains(m[1], "export") || strings.Contains(m[3], "$") {
			return "", fmt.Errorf("shell syntax in literal Java environment file requires review")
		}
	}
	return rewriteJavaEnvironment(data, home)
}

var systemJavaEnvironmentPaths = []string{"/etc/environment", "/etc/profile", "/etc/bashrc", "/etc/bash.bashrc", "/root/.bash_profile", "/root/.bashrc"}
var systemJavaProfileGlob = "/etc/profile.d/*.sh"

func systemEnvironmentSnapshots(ctx context.Context, run javaRunner) ([]serviceJavaFile, error) {
	paths := append([]string{}, systemJavaEnvironmentPaths...)
	if systemJavaProfileGlob != "" {
		matches, err := filepath.Glob(systemJavaProfileGlob)
		if err != nil {
			return nil, err
		}
		paths = append(paths, matches...)
	}
	seen := map[string]bool{javaProfilePath: true}
	var files []serviceJavaFile
	for _, path := range paths {
		if seen[path] {
			continue
		}
		seen[path] = true
		data, meta, err := captureJavaFile(ctx, run, path)
		if err != nil {
			return nil, err
		}
		// Snapshot missing files too: creation after preview must invalidate it.
		files = append(files, serviceJavaFile{path: path, before: data, after: data, metadata: meta})
	}
	return files, nil
}

func planSystemJavaEnvironment(ctx context.Context, run javaRunner, home string) ([]serviceJavaFile, error) {
	files, err := systemEnvironmentSnapshots(ctx, run)
	if err != nil {
		return nil, err
	}
	var changes []serviceJavaFile
	for _, file := range files {
		// Do not parse unrelated shell code (normal /etc/profile has dynamic PATH).
		text := string(file.before)
		if !strings.Contains(text, "JAVA_HOME") && !strings.Contains(text, "JRE_HOME") && !hasLiteralJDKPath(text) {
			continue
		}
		updated, e := rewriteJavaEnvironment(text, home)
		if filepath.Base(file.path) == "environment" {
			updated, e = rewriteLiteralEnvironmentFile(text, home)
		}
		if e != nil {
			return nil, fmt.Errorf("%s: %w", file.path, e)
		}
		if updated != text {
			file.after = []byte(updated)
			changes = append(changes, file)
		}
	}
	return changes, nil
}

func hasLiteralJDKPath(text string) bool {
	for _, line := range strings.Split(text, "\n") {
		m := literalJavaAssignment.FindStringSubmatch(line)
		if m == nil || m[2] != "PATH" {
			continue
		}
		value, _, err := environmentValue(m[3])
		if err != nil {
			continue
		}
		changed, err := alignJavaPath(value, "/__tantor_probe__")
		if err == nil && changed != value {
			return true
		}
	}
	return false
}

func planJavaConfiguration(ctx context.Context, run javaRunner, services []ServiceTarget, home string) ([]serviceJavaFile, error) {
	files, err := planServiceJava(ctx, run, services, home)
	if err != nil {
		return nil, err
	}
	global, err := planSystemJavaEnvironment(ctx, run, home)
	if err != nil {
		return nil, err
	}
	seen := map[string]serviceJavaFile{}
	var result []serviceJavaFile
	for _, f := range append(files, global...) {
		if previous, exists := seen[f.path]; exists {
			if string(previous.after) != string(f.after) {
				return nil, fmt.Errorf("conflicting Java environment plan: %s", f.path)
			}
			continue
		}
		seen[f.path] = f
		result = append(result, f)
	}
	return result, nil
}
