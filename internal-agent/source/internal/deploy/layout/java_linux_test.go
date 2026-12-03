//go:build linux

package layout

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"io.translab/tantor-agent/internal/executor"
)

func TestConfiguredAndDiscoveredJava(t *testing.T) {
	home := os.Getenv("TANTOR_TEST_JAVA_HOME")
	if home == "" {
		t.Skip("explicit host Java test path not supplied")
	}
	exec := executor.New(executor.Options{PrivilegeMode: "direct"})
	ctx := context.Background()
	configured, err := ResolveJava(ctx, exec, home, "kafka", []int{17, 21})
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(filepath.Join(home, "bin", "java"))
	if err != nil || configured.Home != filepath.Dir(filepath.Dir(resolved)) {
		t.Fatalf("configured home was not pinned to its executable: %+v, %v", configured, err)
	}
	missing := "/usr/lib/jvm/tantor-java-fallback-test-missing"
	if _, err := os.Lstat(missing); !os.IsNotExist(err) {
		t.Fatal("test requires an absent configured path")
	}
	discovered, err := ResolveJava(ctx, exec, missing, "kafka", []int{17, 21})
	if err != nil || !ApprovedJavaHome(discovered.Home) {
		t.Fatalf("failed to find a local JDK for the missing path: %+v, %v", discovered, err)
	}
	if _, err = ResolveJava(ctx, exec, home, "kafka", []int{99}); err == nil {
		t.Fatal("an explicitly configured unsupported Java version passed")
	}
	t.Logf("configured Java %d at %s; fallback Java %d at %s", configured.Major, configured.Home, discovered.Major, discovered.Home)
}
