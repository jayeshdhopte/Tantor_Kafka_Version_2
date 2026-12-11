//go:build linux

package javaupgrade

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"io.translab/tantor-agent/pkg/api"
)

type rpmFixture struct {
	*kafkaOnlyExecutor
	info                            RPMPackageInfo
	installed, failInstall, dbDrift bool
	transactions                    []string
}

func (f *rpmFixture) Run(c context.Context, cmd string, args ...string) (string, string, error) {
	if cmd == f.info.JavaBinary {
		if !f.installed {
			return "", "", fmt.Errorf("target RPM absent")
		}
		return "openjdk 21.0.13", "", nil
	}
	if cmd == "/usr/bin/java" && f.current == f.info.JavaBinary {
		return "openjdk 21.0.13", "", nil
	}
	return f.kafkaOnlyExecutor.Run(c, cmd, args...)
}
func (f *rpmFixture) RunSudo(c context.Context, cmd string, args ...string) (string, string, error) {
	dest := ""
	if len(args) > 0 {
		dest = args[len(args)-1]
	}
	if cmd == "uname" {
		return "x86_64", "", nil
	}
	if cmd == "dnf" && dest == "--version" {
		return "4.14.0", "", nil
	}
	if cmd == "test" && (dest == f.info.JDKHome) {
		if f.installed {
			return "", "", fmt.Errorf("already exists")
		}
		return "", "", nil
	}
	if cmd == "stat" && dest == filepath.Dir(f.info.JDKHome) {
		return "directory:755:0", "", nil
	}
	if cmd == "readlink" && (dest == filepath.Dir(f.info.JDKHome) || dest == f.info.JavaBinary || dest == f.info.JDKHome) {
		return dest, "", nil
	}
	if cmd == "rpm" {
		switch args[0] {
		case "-qa":
			rows := []string{"test-jdk\t0\t17.0.21\t1\tx86_64"}
			if f.installed {
				rows = append(rows, "test-jdk\t0\t21.0.13\t1\tx86_64")
			}
			if f.dbDrift {
				rows = append(rows, "unexpected\t0\t1\t1\tx86_64")
			}
			sort.Strings(rows)
			return strings.Join(rows, "\n"), "", nil
		case "-q":
			return "90abcdef\tTEST signing key", "", nil
		case "--checksig":
			return "Header V4 RSA/SHA256 Signature, key ID 90abcdef: OK\nHeader SHA256 digest: OK", "", nil
		case "-qp":
			return rpmManifest(f.info.JDKHome), "", nil
		case "-V":
			return "", "", nil
		case "-e":
			f.transactions = append(f.transactions, "rpm "+strings.Join(args, " "))
			if !strings.Contains(strings.Join(args, " "), "--test") {
				f.installed = false
			}
			return "", "", nil
		}
	}
	if cmd == "dnf" && args[0] == "install" {
		f.transactions = append(f.transactions, "dnf "+strings.Join(args, " "))
		if !strings.Contains(strings.Join(args, " "), "tsflags=test,") {
			f.installed = true
			if f.failInstall {
				return "", "", fmt.Errorf("injected partial transaction error")
			}
		}
		return "installed", "", nil
	}
	if cmd == "env" && len(args) > 1 && args[0] == "-i" && f.current == f.info.JavaBinary {
		return f.info.JavaBinary + "\n" + f.info.JDKHome + "\nopenjdk 21.0.13", "", nil
	}
	if cmd == "readlink" && strings.HasPrefix(dest, "/proc/") && !f.unrelated {
		return f.current, "", nil
	}
	if cmd == "systemctl" && args[0] == "start" && f.runtimeTarget == "" && !f.unrelated {
		return f.crossExecutor.RunSudo(c, cmd, args...)
	}
	if !f.unrelated {
		return f.crossExecutor.RunSudo(c, cmd, args...)
	}
	return f.kafkaOnlyExecutor.RunSudo(c, cmd, args...)
}

func rpmManifest(home string) string {
	return home + "/release\t100644\t|\n" + home + "/bin/java\t100755\t|"
}
func rpmFixtureSetup(t *testing.T, shared bool) (*rpmFixture, *api.Task) {
	base, task := crossFixture(t)
	oldRoot, oldPolicy, oldInspect, oldPin := runtimeUnitRoot, rpmTrustedKeysPath, inspectTransactionRPM, pinRPMForAssessment
	runtimeUnitRoot = filepath.Join(filepath.Dir(base.originalHome), "overrides")
	rpmTrustedKeysPath = filepath.Join(filepath.Dir(base.originalHome), "trusted-keys")
	if err := os.WriteFile(rpmTrustedKeysPath, []byte("1234567890abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		runtimeUnitRoot, rpmTrustedKeysPath, inspectTransactionRPM, pinRPMForAssessment = oldRoot, oldPolicy, oldInspect, oldPin
	})
	f := &rpmFixture{kafkaOnlyExecutor: &kafkaOnlyExecutor{crossExecutor: base}, info: RPMPackageInfo{Name: "test-jdk", Epoch: "0", Version: "21.0.13", Release: "1", Architecture: "x86_64", ReleaseJavaVersion: "21.0.13", JDKHome: "/usr/lib/jvm/jdk-21.0.13-test", JavaBinary: "/usr/lib/jvm/jdk-21.0.13-test/bin/java"}}
	pinRPMForAssessment = func(path string) (string, func(), error) { return path, func() {}, nil }
	f.unrelated = shared
	inspectTransactionRPM = func(string, string) (RPMPackageInfo, error) { return f.info, nil }
	task.Parameters["package_format"] = "RPM"
	task.Parameters["file_name"] = "jdk.rpm"
	return f, task
}
func confirmRPMFixture(t *testing.T, f *rpmFixture, task *api.Task) {
	t.Helper()
	task.Parameters["operation"] = "PREVIEW"
	var log strings.Builder
	if err := Run(context.Background(), f, task, &log); err != nil {
		t.Fatal(err, log.String())
	}
	if f.installed || len(f.transactions) > 0 || len(f.calls) > 0 {
		t.Fatal("preview changed packages or services")
	}
	var preview UpgradePreview
	for _, line := range strings.Split(log.String(), "\n") {
		if strings.HasPrefix(line, "JAVA_UPGRADE_PREVIEW ") {
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "JAVA_UPGRADE_PREVIEW ")), &preview); err != nil {
				t.Fatal(err)
			}
		}
	}
	if preview.Fingerprint == "" {
		t.Fatal("missing approval fingerprint")
	}
	task.Parameters["operation"] = ""
	task.Parameters["upgrade_mode"] = string(preview.Mode)
	task.Parameters["preview_fingerprint"] = preview.Fingerprint
}

func TestRPMUpgradePreservesApprovalAndDurableRollback(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint(shared), func(t *testing.T) {
			f, task := rpmFixtureSetup(t, shared)
			confirmRPMFixture(t, f, task)
			var log strings.Builder
			if err := Run(context.Background(), f, task, &log); err != nil {
				t.Fatal(err, log.String())
			}
			if !f.installed {
				t.Fatal("target RPM missing")
			}
			if shared && (len(f.forbidden) > 0 || f.current != filepath.Join(f.originalHome, "bin/java")) {
				t.Fatal("shared-node system Java changed")
			}
			for _, cmd := range f.transactions {
				for _, guard := range []string{"--disablerepo=*", "--disableplugin=*", "installonlypkgs=test-jdk", "installonly_limit=0", "noscripts,notriggers"} {
					if !strings.Contains(cmd, guard) {
						t.Fatal("missing transaction guard", cmd)
					}
				}
			}
			rollback := *task
			rollback.Parameters = map[string]string{}
			for k, v := range task.Parameters {
				rollback.Parameters[k] = v
			}
			rollback.Parameters["operation"] = "ROLLBACK"
			rollback.Parameters["recovery_work"] = f.work
			rollback.Parameters["recovery_task_id"] = task.TaskID
			log.Reset()
			if err := Run(context.Background(), f, &rollback, &log); err != nil {
				t.Fatal(err, log.String())
			}
			if f.installed || !strings.Contains(log.String(), "JAVA_CROSS_ROLLBACK_VERIFIED") {
				t.Fatal("RPM rollback not verified", log.String())
			}
		})
	}
}

func TestRPMFailedInstallRestoresOriginalKafkaAndPackageState(t *testing.T) {
	f, task := rpmFixtureSetup(t, true)
	confirmRPMFixture(t, f, task)
	f.failInstall = true
	var log strings.Builder
	err := Run(context.Background(), f, task, &log)
	if err == nil || !strings.Contains(err.Error(), "partial transaction") || f.installed || len(f.forbidden) > 0 {
		t.Fatal(err, log.String())
	}
	if !f.active["broker.service"] || f.active["controller.service"] {
		t.Fatal("original Kafka service states not restored", f.active)
	}
}

func TestRPMPreviewRejectsDatabaseDrift(t *testing.T) {
	f, task := rpmFixtureSetup(t, true)
	confirmRPMFixture(t, f, task)
	f.dbDrift = true
	var log strings.Builder
	err := Run(context.Background(), f, task, &log)
	if err == nil || !strings.Contains(err.Error(), "preview is stale") || f.installed || len(f.transactions) > 0 || len(f.calls) > 0 {
		t.Fatal(err, log.String())
	}
}

func TestRPMExclusiveLayoutRejectsReplacementAndEscapingFiles(t *testing.T) {
	info := RPMPackageInfo{JDKHome: "/usr/lib/jvm/jdk-21.0.13", JavaBinary: "/usr/lib/jvm/jdk-21.0.13/bin/java", ReleaseJavaVersion: "21.0.13"}
	if err := validateParallelRPMLayout(info, rpmManifest(info.JDKHome), "/usr/lib/jvm/jdk-17.0.21"); err != nil {
		t.Fatal(err)
	}
	for _, files := range []string{"/usr/bin/java\t100755\t|", info.JDKHome + "/lib/link\t120777\t../../../etc|", info.JDKHome + "/bin/java\t104755\t|", info.JDKHome + "/device\t020600\t|"} {
		if err := validateParallelRPMLayout(info, files, ""); err == nil {
			t.Fatal("unsafe RPM layout accepted", files)
		}
	}
	if err := validateParallelRPMLayout(info, rpmManifest(info.JDKHome), info.JDKHome); err == nil {
		t.Fatal("original JDK replacement accepted")
	}
}

func TestRPMTargetStartFailureRestoresPackageAndServiceState(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint(shared), func(t *testing.T) {
			f, task := rpmFixtureSetup(t, shared)
			confirmRPMFixture(t, f, task)
			f.failStart = true
			var log strings.Builder
			err := Run(context.Background(), f, task, &log)
			if err == nil || !strings.Contains(err.Error(), "target start failure") || f.installed || !f.active["broker.service"] || f.active["controller.service"] {
				t.Fatal(err, f.active, log.String())
			}
		})
	}
}
func TestRPMStoppedServicesRemainPendingWithoutAutomaticStart(t *testing.T) {
	f, task := rpmFixtureSetup(t, false)
	f.active["broker.service"] = false
	confirmRPMFixture(t, f, task)
	var log strings.Builder
	if err := Run(context.Background(), f, task, &log); err != nil {
		t.Fatal(err, log.String())
	}
	if !f.installed || f.active["broker.service"] || f.active["controller.service"] || !strings.Contains(log.String(), "CONFIGURED_PENDING_START_VERIFICATION") {
		t.Fatal("stopped services lost pending state", log.String())
	}
}
func TestRPMRejectsRevokedSigningPolicyBeforeServiceChanges(t *testing.T) {
	f, task := rpmFixtureSetup(t, false)
	if err := os.WriteFile(rpmTrustedKeysPath, []byte("1111111111111111"), 0600); err != nil {
		t.Fatal(err)
	}
	task.Parameters["operation"] = "PREVIEW"
	var log strings.Builder
	err := Run(context.Background(), f, task, &log)
	if err == nil || !strings.Contains(err.Error(), "untrusted key") || f.installed || len(f.calls) > 0 || len(f.transactions) > 0 {
		t.Fatal(err, log.String())
	}
}

func TestRPMPinnedArchiveSurvivesPathReplacementAndRejectsUnsafeSources(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("root-owned RPM inode fixture")
	}
	path := filepath.Join(t.TempDir(), "package.rpm")
	if err := os.WriteFile(path, []byte("approved bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	pinned, closePin, err := pinRPMArchive(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closePin()
	if err = os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("replacement bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	bytes, err := os.ReadFile(pinned)
	if err != nil || string(bytes) != "approved bytes" {
		t.Fatal("RPM path replacement changed pinned bytes", err)
	}
	if err = os.Chmod(path, 0666); err != nil {
		t.Fatal(err)
	}
	if _, close, e := pinRPMArchive(path); e == nil {
		close()
		t.Fatal("writable staged RPM accepted")
	}
	if err = os.Symlink(path, path+".link"); err != nil {
		t.Fatal(err)
	}
	if _, close, e := pinRPMArchive(path + ".link"); e == nil {
		close()
		t.Fatal("symlinked staged RPM accepted")
	}
}
