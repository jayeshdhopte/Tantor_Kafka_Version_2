package javaupgrade

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

func TestJavaProfileUpgradeAndRollback(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux Java profile permissions and shell")
	}
	for _, existing := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "java.sh")
		original := []byte("# administrator Java selection\nexport JAVA_HOME=/opt/previous-jdk\nexport PATH=$JAVA_HOME/bin:$PATH\n")
		if existing {
			if err := os.WriteFile(path, original, 0644); err != nil {
				t.Fatal(err)
			}
		}
		saved, err := captureJavaProfile(path)
		if err != nil {
			t.Fatal(err)
		}
		run := func(_ context.Context, cmd string, args ...string) (string, error) {
			switch cmd {
			case "sh", "base64":
				return localJavaFileCommand(context.Background(), cmd, args...)
			case "mkdir":
				return "", os.MkdirAll(args[len(args)-1], 0755)
			case "install":
				b, e := os.ReadFile(args[len(args)-2])
				if e != nil {
					return "", e
				}
				return "", os.WriteFile(args[len(args)-1], b, 0644)
			case "rm":
				e := os.Remove(args[len(args)-1])
				if os.IsNotExist(e) {
					e = nil
				}
				return "", e
			}
			t.Fatalf("unexpected command: %s", cmd)
			return "", nil
		}
		if err = saved.apply(context.Background(), run, "/target/jdk"); err != nil {
			t.Fatal(err)
		}
		if shell, err := exec.LookPath("bash"); err == nil && runtime.GOOS != "windows" {
			out, e := exec.Command(shell, "-c", `. "$1"; printf '%s' "$JAVA_HOME"`, "test", path).CombinedOutput()
			if e != nil || string(out) != "/target/jdk" {
				t.Fatalf("shell selection: %s %v", out, e)
			}
		}
		if err = saved.restore(context.Background(), run); err != nil {
			t.Fatal(err)
		}
		b, e := os.ReadFile(path)
		if existing && (e != nil || string(b) != string(original)) {
			t.Fatalf("original not restored: %s %v", b, e)
		}
		if !existing && !os.IsNotExist(e) {
			t.Fatal("new profile not removed")
		}
	}
}

func TestJavaProfileRejectsCustomConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "java.sh")
	if err := os.WriteFile(path, []byte("export JAVA_HOME=/old\ncustom_command\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := captureJavaProfile(path); err == nil {
		t.Fatal("custom profile accepted")
	}
}
