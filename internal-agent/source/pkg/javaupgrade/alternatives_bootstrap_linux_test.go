//go:build linux

package javaupgrade

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPlainJavaMigratesToPrivateAlternativesAndRestores(t *testing.T) {
	tool, err := exec.LookPath("update-alternatives")
	if err != nil {
		t.Skip("Debian alternatives tool unavailable")
	}
	root := t.TempDir()
	master, admin, links := filepath.Join(root, "java"), filepath.Join(root, "state"), filepath.Join(root, "alternatives")
	for _, p := range []string{admin, links} {
		if err = os.Mkdir(p, 0755); err != nil {
			t.Fatal(err)
		}
	}
	old, target := filepath.Join(root, "old-java"), filepath.Join(root, "new-java")
	for _, p := range []string{old, target} {
		if err = os.WriteFile(p, []byte("unchanged"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.Symlink(old, master); err != nil {
		t.Fatal(err)
	}
	invoke := func(args ...string) (string, error) {
		for _, a := range args {
			if strings.HasPrefix(a, "/usr/") || strings.HasPrefix(a, "/etc/") {
				return "", fmt.Errorf("refusing host path %s", a)
			}
		}
		out, e := exec.Command(tool, append([]string{"--altdir", links, "--admindir", admin}, args...)...).CombinedOutput()
		return strings.ReplaceAll(strings.TrimSpace(string(out)), "Link: "+master, "Link: /usr/bin/java"), e
	}
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		switch cmd {
		case "sh":
			if _, e := os.Stat(filepath.Join(admin, "java")); !os.IsNotExist(e) {
				return "", fmt.Errorf("registry exists")
			}
			if args[len(args)-1] == "tantor-java-manager-probe" {
				return "update-alternatives", nil
			}
			return "", nil
		case "env":
			private := append([]string{}, args[2:]...)
			if private[0] == "--install" {
				private[1] = master
			}
			return invoke(private...)
		case "readlink":
			p := args[len(args)-1]
			if p == "/usr/bin/java" {
				p = master
			}
			if args[0] == "--" {
				value, e := os.Readlink(p)
				if value == filepath.Join(links, "java") {
					value = "/etc/alternatives/java"
				}
				return value, e
			}
			return filepath.EvalSymlinks(p)
		case "mktemp":
			return "/usr/bin/.tantor-java-TEST", nil
		case "ln":
			return "", nil
		case "mv":
			if err := os.Remove(master); err != nil && !os.IsNotExist(err) {
				return "", err
			}
			return "", os.Symlink(old, master)
		case "rm":
			return "", nil
		}
		return "", fmt.Errorf("unexpected %s %v", cmd, args)
	}
	ctx := context.Background()
	saved, err := prepareSystemAlternatives(ctx, run, old, old, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = saved.verify(ctx, run, old, old); err != nil {
		t.Fatal(err)
	}
	selected, err := saved.selectTarget(ctx, run, target)
	if err != nil {
		t.Fatal(err)
	}
	if err = selected.verify(ctx, run, old, target); err != nil {
		t.Fatal(err)
	}
	if err = saved.restore(ctx, run, old, old); err != nil {
		t.Fatal(err)
	}
	if err = saved.verify(ctx, run, old, old); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(old)
	if string(data) != "unchanged" {
		t.Fatal("previous Java modified")
	}
}

func TestDetachedRegistryOrUnavailableManagerBlocksSystemMode(t *testing.T) {
	_, err := prepareSystemAlternatives(context.Background(), func(context.Context, string, ...string) (string, error) {
		return "", fmt.Errorf("detached registry or missing tool")
	}, "/old/java", "/old/java", nil)
	if err == nil {
		t.Fatal("unsafe plain-link migration accepted")
	}
}
