package layout

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestRuntimePreparationResumesAndRejectsForeignFilesAndSymlinks(t *testing.T) {
	root, e := os.MkdirTemp("/var/tmp", "tantor-layout-test-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(root)
	source := filepath.Join(root, "cache")
	dest := filepath.Join(root, "install")
	for _, dir := range []string{"bin", "libs"} {
		if e := os.MkdirAll(filepath.Join(source, dir), 0755); e != nil {
			t.Fatal(e)
		}
	}
	file := filepath.Join(source, "bin", "kafka-server-start.sh")
	os.WriteFile(file, []byte("verified fixture"), 0755)
	defer syscall.Umask(syscall.Umask(0077))
	if e := PrepareRuntime(context.Background(), source, dest); e != nil {
		t.Fatal(e)
	}
	for _, path := range []string{dest, filepath.Join(dest, "bin"), filepath.Join(dest, "libs")} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0755 {
			t.Fatalf("runtime directory %s has mode %04o", path, info.Mode().Perm())
		}
	}
	if e := PrepareRuntime(context.Background(), source, dest); e != nil {
		t.Fatal("resume", e)
	}
	target := filepath.Join(dest, "bin", "kafka-server-start.sh")
	os.WriteFile(target, []byte("foreign bytes"), 0755)
	if e := PrepareRuntime(context.Background(), source, dest); e == nil {
		t.Fatal("overwrote foreign runtime")
	}
	if b, _ := os.ReadFile(target); string(b) != "foreign bytes" {
		t.Fatal("foreign runtime mutated")
	}
	os.Remove(target)
	os.Symlink(file, target)
	if e := PrepareRuntime(context.Background(), source, dest); e == nil {
		t.Fatal("accepted symlink target")
	}
}
