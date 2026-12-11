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

// Exercise the real OS tool with private link/admin directories, never the
// machine's Java links, packages, services or alternatives database.
func TestRealAlternativesPrivateRegistry(t *testing.T) {
	tool, err := exec.LookPath("update-alternatives")
	if err != nil {
		t.Skip("Debian alternatives tool unavailable")
	}
	originalLink, err := os.Readlink("/usr/bin/java")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"auto", "manual"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			altDir, adminDir, master := filepath.Join(dir, "links"), filepath.Join(dir, "state"), filepath.Join(dir, "java")
			for _, d := range []string{altDir, adminDir} {
				if err := os.Mkdir(d, 0755); err != nil {
					t.Fatal(err)
				}
			}
			invoke := func(args ...string) (string, error) {
				for _, arg := range args {
					if strings.HasPrefix(arg, "/usr/") || strings.HasPrefix(arg, "/etc/") {
						return "", fmt.Errorf("test refuses host path: %s", arg)
					}
				}

				cmd := exec.Command(tool, append([]string{"--altdir", altDir, "--admindir", adminDir}, args...)...)
				cmd.Env = append(os.Environ(), "LC_ALL=C")
				out, err := cmd.CombinedOutput()
				if err != nil {
					return "", fmt.Errorf("%w: %s", err, out)
				}
				return strings.TrimSpace(string(out)), nil
			}
			paths := []string{filepath.Join(dir, "jdkA", "bin", "java"), filepath.Join(dir, "jdkB", "bin", "java")}
			for i, p := range paths {
				if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte("fixture"), 0755); err != nil {
					t.Fatal(err)
				}
				if _, err := invoke("--install", master, "java", p, fmt.Sprint((i+1)*10)); err != nil {
					t.Fatal(err)
				}
			}
			selected := paths[1]
			if mode == "manual" {
				selected = paths[0]
				if _, err := invoke("--set", "java", selected); err != nil {
					t.Fatal(err)
				}
			}
			run := javaRunner(func(_ context.Context, cmd string, args ...string) (string, error) {
				if cmd == "env" && len(args) >= 4 && args[1] == "update-alternatives" {
					privateArgs := append([]string{}, args[2:]...)
					if privateArgs[0] == "--install" {
						if privateArgs[1] != "/usr/bin/java" {
							return "", fmt.Errorf("unexpected master")
						}
						privateArgs[1] = master
					}
					out, err := invoke(privateArgs...)
					return strings.ReplaceAll(out, "Link: "+master, "Link: /usr/bin/java"), err
				}
				if cmd == "readlink" {
					p := args[len(args)-1]
					if p == "/usr/bin/java" {
						if len(args) == 2 {
							return "/etc/alternatives/java", nil
						}
						p = master
					}
					return filepath.EvalSymlinks(p)
				}
				return "", fmt.Errorf("unexpected command: %s %v", cmd, args)
			})
			saved, err := captureJavaAlternatives(context.Background(), run, "/etc/alternatives/java", selected)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := invoke("--set", "java", paths[1]); err != nil {
				t.Fatal(err)
			}
			if err := saved.restore(context.Background(), run, "/etc/alternatives/java", selected); err != nil {
				t.Fatal(err)
			}
			// Register a separate new installation; switch without changing the
			// original executable, then remove only our registration on rollback.
			newBinary := filepath.Join(dir, "jdk-new", "bin", "java")
			if err := os.MkdirAll(filepath.Dir(newBinary), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(newBinary, []byte("new fixture"), 0755); err != nil {
				t.Fatal(err)
			}
			chosen, err := saved.selectTarget(context.Background(), run, newBinary)
			if err != nil {
				t.Fatal(err)
			}
			if err = chosen.verify(context.Background(), run, "/etc/alternatives/java", newBinary); err != nil {
				t.Fatal(err)
			}
			if err = saved.restore(context.Background(), run, "/etc/alternatives/java", selected); err != nil {
				t.Fatal(err)
			}
			out, err := invoke("--query", "java")
			if err != nil || strings.ReplaceAll(out, "Link: "+master, "Link: /usr/bin/java") != saved.Snapshot {
				t.Fatalf("registration/priority/mode/selection not restored: %s %v", out, err)
			}
		})
	}
	if after, err := os.Readlink("/usr/bin/java"); err != nil || after != originalLink {
		t.Fatal("host Java link changed")
	}
}
