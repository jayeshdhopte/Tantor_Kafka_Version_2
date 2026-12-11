//go:build linux

package javaupgrade

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// This opt-in test performs real offline DNF/RPM transactions. It is permitted
// only in the explicitly prepared disposable container, never a lab/tenant VM.
func TestRPMOfflineLiveTransaction(t *testing.T) {
	if os.Getenv("TANTOR_RPM_LIVE_FIXTURE") != "1" {
		t.Skip("requires the isolated signed-RPM container fixture")
	}
	marker, err := os.ReadFile("/root/TANTOR_ISOLATED_RPM_TEST")
	if err != nil || string(marker) != "disposable-rpm-test\n" {
		t.Fatal("isolated fixture marker missing")
	}
	if _, err = os.Stat("/.dockerenv"); err != nil {
		t.Fatal("this test must run inside a disposable Docker container")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		out, e := exec.CommandContext(c, cmd, args...).CombinedOutput()
		if e != nil {
			return "", fmt.Errorf("%s: %w: %s", cmd, e, out)
		}
		return strings.TrimSpace(string(out)), nil
	}
	archive := "/root/rpmbuild/RPMS/x86_64/tantor-test-jdk-21.0.13-1.x86_64.rpm"
	checksum, err := run(ctx, "sha256sum", "--", archive)
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Fields(checksum)[0]
	oldHome := "/usr/lib/jvm/tantor-test-jdk-17.0.21"
	oldLink, err := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
	if err != nil {
		t.Fatal(err)
	}
	assertOld := func(t *testing.T) {
		t.Helper()
		if _, e := run(ctx, "sha256sum", "-c", "/root/old-jdk-baseline.sha256"); e != nil {
			t.Fatal("old JDK changed", e)
		}
		link, e := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
		if e != nil || link != oldLink {
			t.Fatal("system Java changed", link, e)
		}
		version, e := run(ctx, "/usr/bin/java", "--version")
		if e != nil || !strings.Contains(version, "17.0.21") {
			t.Fatal(version, e)
		}
		for _, marker := range []string{"/root/UNSAFE_RPM_SCRIPT_EXECUTED", "/root/UNSAFE_RPM_ERASE_SCRIPT_EXECUTED", "/root/UNSAFE_RPM_FILETRIGGER_EXECUTED", "/root/UNSAFE_RPM_TRANSFILETRIGGER_EXECUTED"} {
			if _, e := os.Stat(marker); !os.IsNotExist(e) {
				t.Fatal("RPM script/trigger executed", marker, e)
			}
		}
	}
	if oldLink != oldHome+"/bin/java" {
		t.Fatal("fixture system Java is not the original JDK", oldLink)
	}
	assertOld(t)
	for _, partialFailure := range []bool{false, true} {
		t.Run(fmt.Sprint(partialFailure), func(t *testing.T) {
			plan, e := assessRPMTransaction(ctx, run, archive, "21.0.13", digest, oldHome)
			if e != nil {
				t.Fatal(e)
			}
			defer func() {
				if e := plan.rollback(ctx, run, os.Stdout); e != nil {
					t.Error("fixture recovery", e)
				}
			}()
			transactionRun := run
			if partialFailure {
				transactionRun = func(c context.Context, cmd string, args ...string) (string, error) {
					out, e := run(c, cmd, args...)
					if e == nil && cmd == plan.Manager && len(args) > 0 && args[0] == "install" && !strings.Contains(strings.Join(args, " "), "tsflags=test,") {
						return "", fmt.Errorf("injected reporting failure after successful RPM transaction")
					}
					return out, e
				}
			}
			e = plan.install(ctx, transactionRun, os.Stdout)
			if !partialFailure && e != nil {
				t.Fatal(e)
			}
			if partialFailure && (e == nil || !strings.Contains(e.Error(), "injected reporting failure")) {
				t.Fatal("failure injection did not fire", e)
			}
			if e = plan.verify(ctx, run); e != nil {
				t.Fatal(e)
			}
			version, e := run(ctx, plan.Info.JavaBinary, "--version")
			if e != nil || !strings.Contains(version, "21.0.13") {
				t.Fatal(version, e)
			}
			assertOld(t)
			if e = plan.rollback(ctx, run, os.Stdout); e != nil {
				t.Fatal(e)
			}
			if e = plan.verifyDB(ctx, run, false); e != nil {
				t.Fatal(e)
			}
			assertOld(t)
		})
	}
}
