//go:build linux

package javaupgrade

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

type fileCommandRequest struct {
	Name string
	Args []string
}
type fileCommandResponse struct{ Output, Error string }

// A real unprivileged child talks to a root test proxy over inherited pipes.
// This exercises the privileged-executor boundary without editing sudo policy,
// system files or Kafka services. Only private temporary fixtures are changed.
func TestNonRootJavaProfilePreservesPermissions(t *testing.T) {
	if path := os.Getenv("TANTOR_FILE_CHILD"); path != "" {
		if os.Geteuid() == 0 {
			t.Fatal("child must be non-root")
		}
		if _, err := os.ReadFile(path); err == nil {
			t.Fatal("fixture must not be directly readable")
		}
		reader, writer := os.NewFile(3, "response"), os.NewFile(4, "request")
		defer reader.Close()
		defer writer.Close()
		enc, dec := json.NewEncoder(writer), json.NewDecoder(reader)
		run := javaRunner(func(_ context.Context, name string, args ...string) (string, error) {
			if name == "systemctl" {
				if args[0] == "daemon-reload" {
					return "", nil
				}
				if args[1] == "--property=FragmentPath" {
					return filepath.Join(filepath.Dir(path), "kafka.service"), nil
				}
				if args[1] == "--property=DropInPaths" {
					return "", nil
				}
				return "", fmt.Errorf("unexpected systemctl fixture query")
			}
			if err := enc.Encode(fileCommandRequest{name, args}); err != nil {
				return "", err
			}
			var reply fileCommandResponse
			if err := dec.Decode(&reply); err != nil {
				return "", err
			}
			if reply.Error != "" {
				return "", fmt.Errorf("%s", reply.Error)
			}
			return reply.Output, nil
		})
		p, err := captureJavaProfileContext(context.Background(), run, path)
		if err != nil {
			t.Fatal(err)
		}
		if p.metadata.Mode != "0640" || p.metadata.UID != "0" || p.metadata.GID != "12345" {
			t.Fatalf("wrong original attributes: %+v", p.metadata)
		}
		if err = p.apply(context.Background(), run, "/srv/java/current"); err != nil {
			t.Fatal(err)
		}
		if err = p.restore(context.Background(), run); err != nil {
			t.Fatal(err)
		}
		serviceUnitRoots = []string{filepath.Dir(path) + "/"}
		files, err := planServiceJava(context.Background(), run, []ServiceTarget{{Name: "kafka.service"}}, "/srv/java/current")
		if err != nil || len(files) != 1 {
			t.Fatalf("non-root unit capture: %v", err)
		}
		if err = applyServiceJava(context.Background(), run, files, false); err != nil {
			t.Fatal(err)
		}
		if err = applyServiceJava(context.Background(), run, files, true); err != nil {
			t.Fatal(err)
		}
		legacy := filepath.Join(filepath.Dir(path), "legacy.conf")
		legacyData, legacyMeta, err := captureJavaFile(context.Background(), run, legacy)
		if err != nil {
			t.Fatal(err)
		}
		if err = restoreRuntimeOverrides(context.Background(), run, []runtimeOverride{{path: legacy, original: legacyData, existed: true, metadata: legacyMeta}}); err != nil {
			t.Fatal(err)
		}
		return
	}
	if os.Geteuid() != 0 {
		t.Skip("root required to launch restricted test child")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "java.sh")
	original := []byte("# private profile\nexport JAVA_HOME=/old/jdk\nexport PATH=$JAVA_HOME/bin:$PATH\n\n")
	if err := os.WriteFile(path, original, 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(path, 0, 12345); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"kafka.service", "legacy.conf"} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("[Service]\nEnvironment=JAVA_HOME=/old/jdk\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(p, 0, 12345); err != nil {
			t.Fatal(err)
		}
	}
	reqRead, reqWrite, _ := os.Pipe()
	respRead, respWrite, _ := os.Pipe()
	defer reqRead.Close()
	defer respWrite.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestNonRootJavaProfilePreservesPermissions$")
	cmd.Env = append(os.Environ(), "TANTOR_FILE_CHILD="+path, "TMPDIR=/tmp")
	cmd.ExtraFiles = []*os.File{respRead, reqWrite}
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534, Groups: []uint32{}}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		dec, enc := json.NewDecoder(reqRead), json.NewEncoder(respWrite)
		for {
			var request fileCommandRequest
			if dec.Decode(&request) != nil {
				return
			}
			var reply fileCommandResponse
			switch request.Name {
			case "sh", "base64", "mkdir", "install", "rm":
				out, err := localJavaFileCommand(context.Background(), request.Name, request.Args...)
				reply.Output = out
				if err != nil {
					reply.Error = err.Error()
				}
			default:
				reply.Error = "unexpected test command"
			}
			if enc.Encode(reply) != nil {
				return
			}
		}
	}()
	out, err := cmd.CombinedOutput()
	reqWrite.Close()
	respRead.Close()
	<-done
	if err != nil {
		t.Fatalf("non-root child failed: %v\n%s", err, out)
	}
	if err := verifyCapturedJavaFile(context.Background(), nil, path, original, &javaFileMetadata{"0640", "0", "12345"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"kafka.service", "legacy.conf"} {
		if err := verifyCapturedJavaFile(context.Background(), nil, filepath.Join(dir, name), []byte("[Service]\nEnvironment=JAVA_HOME=/old/jdk\n"), &javaFileMetadata{"0600", "0", "12345"}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestJavaFileRejectsUnsafeAndChangedFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "unit")
	if err := os.WriteFile(path, []byte("[Service]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	data, metadata, err := captureJavaFile(context.Background(), nil, path)
	if err != nil || metadata.Mode != "0600" {
		t.Fatalf("capture: %+v %v", metadata, err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if err := verifyCapturedJavaFile(context.Background(), nil, path, data, metadata); err == nil {
		t.Fatal("permission drift accepted")
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{link, dir} {
		if _, _, err := captureJavaFile(context.Background(), nil, p); err == nil {
			t.Fatalf("unsafe configuration accepted: %s", p)
		}
	}
	_, _, err = captureJavaFile(context.Background(), func(context.Context, string, ...string) (string, error) { return "", fmt.Errorf("sudo denied") }, path)
	if err == nil || !strings.Contains(err.Error(), "sudo denied") {
		t.Fatal("privilege denial hidden")
	}
}
