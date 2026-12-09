package javaupgrade

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

// Only manage the simple Java profile, never arbitrary administrator scripts.
var javaProfilePath = "/etc/profile.d/java.sh"

type javaProfile struct {
	path     string
	original []byte
	existed  bool
	home     string
	metadata *javaFileMetadata
}

func captureJavaProfile(path string, runners ...javaRunner) (javaProfile, error) {
	var run javaRunner
	if len(runners) > 0 {
		run = runners[0]
	}
	return captureJavaProfileContext(context.Background(), run, path)
}

func captureJavaProfileContext(ctx context.Context, run javaRunner, path string) (javaProfile, error) {
	p := javaProfile{path: path}
	var err error
	p.original, p.metadata, err = captureJavaFile(ctx, run, path)
	if err != nil {
		return p, err
	}
	if p.metadata == nil {
		return p, nil
	}
	p.existed = true
	home := regexp.MustCompile(`^export JAVA_HOME=(?:/[A-Za-z0-9_./+-]+|"/[A-Za-z0-9_./+-]+")$`)
	var homeCount, pathCount int
	for _, line := range strings.Split(string(p.original), "\n") {
		line = strings.TrimSpace(line)
		switch {
		case line == "" || strings.HasPrefix(line, "#"):
		case home.MatchString(line):
			homeCount++
			p.home = strings.Trim(strings.TrimPrefix(line, "export JAVA_HOME="), "\"")
		case line == `export PATH=$JAVA_HOME/bin:$PATH` || line == `export PATH="$JAVA_HOME/bin:$PATH"`:
			pathCount++
		default:
			return p, fmt.Errorf("custom Java profile requires manual review: %s", path)
		}
	}
	if homeCount != 1 || pathCount != 1 {
		return p, fmt.Errorf("ambiguous Java profile requires manual review: %s", path)
	}
	return p, nil
}

func (p javaProfile) apply(ctx context.Context, run func(context.Context, string, ...string) (string, error), jdk string) error {
	if !regexp.MustCompile(`^/[A-Za-z0-9_./+-]+$`).MatchString(jdk) {
		return fmt.Errorf("unsafe Java profile target")
	}
	data := []byte(fmt.Sprintf("export JAVA_HOME=\"%s\"\nexport PATH=\"$JAVA_HOME/bin:$PATH\"\n", jdk))
	if p.existed {
		lines := strings.Split(string(p.original), "\n")
		for i, line := range lines {
			if strings.HasPrefix(strings.TrimSpace(line), "export JAVA_HOME=") {
				lines[i] = fmt.Sprintf("export JAVA_HOME=\"%s\"", jdk)
			}
		}
		data = []byte(strings.Join(lines, "\n"))
	}
	return writeCapturedJavaFile(ctx, run, p.path, data, p.metadata)
}

func (p javaProfile) restore(ctx context.Context, run func(context.Context, string, ...string) (string, error)) error {
	if p.existed {
		return writeCapturedJavaFile(ctx, run, p.path, p.original, p.metadata)
	}
	_, err := run(ctx, "rm", "-f", "--", p.path)
	return err
}
