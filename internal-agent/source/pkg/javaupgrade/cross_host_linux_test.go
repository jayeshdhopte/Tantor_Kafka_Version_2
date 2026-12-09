//go:build linux

package javaupgrade

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"io.translab/tantor-agent/pkg/api"
)

// Systemctl and /usr/bin/java are simulated; only disposable fixture files
// are renamed. No lab Kafka, system Java, or service files are changed.
type crossExecutor struct{ *separateExecutor }

func (f crossExecutor) Run(c context.Context, cmd string, args ...string) (string, string, error) {
	if cmd == "/usr/bin/java" || strings.HasSuffix(cmd, "/bin/java") {
		path := cmd
		if cmd == "/usr/bin/java" {
			path = f.current
		}
		data, e := os.ReadFile(path)
		if e != nil {
			return "", "", e
		}
		version := "21.0.13"
		if string(data) == "old-jdk" {
			version = "17.0.21"
		}
		return "openjdk " + version, "", nil
	}
	return f.separateExecutor.Run(c, cmd, args...)
}
func (f crossExecutor) RunSudo(c context.Context, cmd string, args ...string) (string, string, error) {
	if cmd == "mkdir" && strings.HasSuffix(args[len(args)-1], ".tantor-upgrade.lock") {
		return "", "", os.Mkdir(args[len(args)-1], 0755)
	}
	if cmd == "systemctl" && args[0] == "cat" {
		data, e := os.ReadFile(filepath.Join(f.unitDir, args[len(args)-1]))
		return string(data), "", e
	}
	if cmd == "readlink" && args[len(args)-1] == f.work {
		return f.work, "", nil
	}
	if cmd == "install" && strings.Contains(args[len(args)-1], "cross-host-recovery.json") {
		data, e := os.ReadFile(args[len(args)-2])
		if e != nil {
			return "", "", e
		}
		return "", "", os.WriteFile(args[len(args)-1], data, 0600)
	}
	if cmd == "mv" && strings.HasSuffix(args[len(args)-1], "cross-host-recovery.json") {
		return "", "", os.Rename(args[len(args)-2], args[len(args)-1])
	}
	return f.separateExecutor.RunSudo(c, cmd, args...)
}

func crossFixture(t *testing.T) (crossExecutor, *api.Task) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("private root-owned recovery receipt fixture")
	}
	root := t.TempDir()
	home := filepath.Join(root, "jdk")
	units := filepath.Join(root, "units")
	oldProfile, oldRoots := javaProfilePath, serviceUnitRoots
	javaProfilePath = filepath.Join(root, "java.sh")
	serviceUnitRoots = []string{"/tmp/"}
	t.Cleanup(func() { javaProfilePath = oldProfile; serviceUnitRoots = oldRoots })
	for _, dir := range []string{filepath.Join(home, "bin"), units} {
		if e := os.MkdirAll(dir, 0755); e != nil {
			t.Fatal(e)
		}
	}
	for _, path := range []string{"bin/java", "release"} {
		if e := os.WriteFile(filepath.Join(home, path), []byte("old-jdk"), 0755); e != nil {
			t.Fatal(e)
		}
	}
	if e := os.WriteFile(javaProfilePath, []byte("export JAVA_HOME="+home+"\nexport PATH=$JAVA_HOME/bin:$PATH\n"), 0644); e != nil {
		t.Fatal(e)
	}
	for _, unit := range []string{"broker.service", "controller.service"} {
		if e := os.WriteFile(filepath.Join(units, unit), []byte("[Service]\nEnvironment=\"JAVA_HOME="+home+"\"\nExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties\n"), 0644); e != nil {
			t.Fatal(e)
		}
	}
	work, e := os.MkdirTemp(root, ".tantor-java-stage-")
	if e != nil {
		t.Fatal(e)
	}
	var buffer bytes.Buffer
	gz := gzip.NewWriter(&buffer)
	tw := tar.NewWriter(gz)
	release := fmt.Sprintf("JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"%s\"\n", map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH])
	for name, body := range map[string]string{"jdk/release": release, "jdk/bin/java": "fixture"} {
		if e = tw.WriteHeader(&tar.Header{Name: name, Mode: 0755, Size: int64(len(body)), Typeflag: tar.TypeReg}); e != nil {
			t.Fatal(e)
		}
		_, _ = tw.Write([]byte(body))
	}
	_ = tw.Close()
	_ = gz.Close()
	f := crossExecutor{&separateExecutor{work: work, current: filepath.Join(home, "bin/java"), originalHome: home, unitDir: units, archive: buffer.Bytes(), targetVersion: "21.0.13", active: map[string]bool{"broker.service": true, "controller.service": false}}}
	pairJSON, _ := json.Marshal(pair())
	task := &api.Task{TaskID: "00000000-0000-4000-8000-000000000006", Checksum: fmt.Sprintf("%x", sha256.Sum256(buffer.Bytes())), Parameters: map[string]string{"artifact_id": "00000000-0000-4000-8000-000000000001", "target_version": "21.0.13", "parcel_dir": "/srv/tantor/parcels", "service_name": "broker", "service_role": "broker", "kafka_home": "/opt/kafka", "health_endpoint": "127.0.0.1:9092", "separate_services": string(pairJSON), "cross_host_rollback": "true"}}
	return f, task
}

func TestCrossHostCompletedUpgradeCanRestoreOriginalState(t *testing.T) {
	f, task := crossFixture(t)
	var output strings.Builder
	if e := Run(context.Background(), f, task, &output); e != nil {
		t.Fatal(e, output.String())
	}
	if !strings.Contains(output.String(), "JAVA_CROSS_RECOVERY "+task.TaskID+" "+f.work) {
		t.Fatal(output.String())
	}
	p := map[string]string{}
	for k, v := range task.Parameters {
		p[k] = v
	}
	p["operation"] = "ROLLBACK"
	p["recovery_task_id"] = task.TaskID
	p["recovery_work"] = f.work
	undo := &api.Task{TaskID: "00000000-0000-4000-8000-000000000007", Parameters: p}
	output.Reset()
	if e := Run(context.Background(), f, undo, &output); e != nil {
		t.Fatal(e, output.String())
	}
	if !f.active["broker.service"] || f.active["controller.service"] {
		t.Fatal("original active/inactive states not preserved")
	}
	if !strings.Contains(output.String(), "JAVA_CROSS_ROLLBACK_VERIFIED "+task.TaskID) {
		t.Fatal(output.String())
	}
	before := len(f.calls)
	if e := Run(context.Background(), f, undo, &output); e != nil {
		t.Fatal("idempotent verification", e)
	}
	if len(f.calls) != before {
		t.Fatal("duplicate recovery restarted services")
	}
}

func TestCrossHostRecoveryRejectsDriftBeforeStopping(t *testing.T) {
	for _, kind := range []string{"wrong task", "unit edit", "new shared process", "interrupted receipt", "missing backup"} {
		t.Run(kind, func(t *testing.T) {
			f, task := crossFixture(t)
			var output strings.Builder
			if e := Run(context.Background(), f, task, &output); e != nil {
				t.Fatal(e)
			}
			p := map[string]string{}
			for k, v := range task.Parameters {
				p[k] = v
			}
			p["operation"] = "ROLLBACK"
			p["recovery_task_id"] = task.TaskID
			p["recovery_work"] = f.work
			switch kind {
			case "wrong task":
				p["recovery_task_id"] = "00000000-0000-4000-8000-000000000099"
			case "unit edit":
				file := filepath.Join(f.unitDir, "broker.service")
				data, _ := os.ReadFile(file)
				_ = os.WriteFile(file, append(data, []byte("# edited\n")...), 0644)
			case "new shared process":
				f.unrelated = true
			case "interrupted receipt":
				file := filepath.Join(f.work, "cross-host-recovery.json")
				data, _ := os.ReadFile(file)
				var r hostRecovery
				_ = json.Unmarshal(data, &r)
				r.Phase = "RESTORING"
				data, _ = json.Marshal(r)
				_ = os.WriteFile(file, data, 0600)
			case "missing backup":
				_ = os.Remove(filepath.Join(f.work, "previous-jdk", "bin", "java"))
			}
			before := len(f.calls)
			if e := Run(context.Background(), f, &api.Task{Parameters: p}, &output); e == nil {
				t.Fatal("unsafe recovery accepted")
			}
			if len(f.calls) != before {
				t.Fatal("service changed before rejection")
			}
		})
	}
}

func TestCrossHostFailedRecoveryRetainsCheckpointAndLock(t *testing.T) {
	f, task := crossFixture(t)
	var output strings.Builder
	if e := Run(context.Background(), f, task, &output); e != nil {
		t.Fatal(e)
	}
	p := map[string]string{}
	for k, v := range task.Parameters {
		p[k] = v
	}
	p["operation"] = "ROLLBACK"
	p["recovery_task_id"] = task.TaskID
	p["recovery_work"] = f.work
	f.failRecovery = true
	undo := &api.Task{Parameters: p}
	if e := Run(context.Background(), f, undo, &output); e == nil {
		t.Fatal("injected recovery failure ignored")
	}
	lock := filepath.Join(filepath.Dir(f.originalHome), "."+filepath.Base(f.originalHome)+".tantor-upgrade.lock")
	if _, e := os.Stat(lock); e != nil {
		t.Fatal("unverified recovery lock lost", e)
	}
	data, e := os.ReadFile(filepath.Join(f.work, "cross-host-recovery.json"))
	if e != nil {
		t.Fatal(e)
	}
	var receipt hostRecovery
	if e = json.Unmarshal(data, &receipt); e != nil || receipt.Phase != "RESTORING" {
		t.Fatal("recovery phase not retained", e)
	}
	before := len(f.calls)
	if e = Run(context.Background(), f, undo, &output); e == nil {
		t.Fatal("interrupted recovery replayed")
	}
	if len(f.calls) != before {
		t.Fatal("interrupted recovery restarted Kafka")
	}
}

func TestCrossHostVerifiedLocalRollbackReportsSafeFailure(t *testing.T) {
	f, task := crossFixture(t)
	f.failStart = true
	var output strings.Builder
	if e := Run(context.Background(), f, task, &output); e == nil {
		t.Fatal("injected upgrade failure ignored")
	}
	if !strings.Contains(output.String(), "JAVA_CROSS_FAILURE_SAFE "+task.TaskID) {
		t.Fatal("verified rollback evidence missing", output.String())
	}
	if !f.active["broker.service"] || f.active["controller.service"] {
		t.Fatal("original service states not restored")
	}
}

func TestCrossHostConcurrentOperationDoesNotReportSafeFailure(t *testing.T) {
	f, task := crossFixture(t)
	var output strings.Builder
	lock := filepath.Join(filepath.Dir(f.originalHome), "."+filepath.Base(f.originalHome)+".tantor-upgrade.lock")
	if e := os.Mkdir(lock, 0755); e != nil {
		t.Fatal(e)
	}
	if e := Run(context.Background(), f, task, &output); e == nil {
		t.Fatal("existing operation lock ignored")
	}
	if strings.Contains(output.String(), "JAVA_CROSS_FAILURE_SAFE") {
		t.Fatal("concurrent operation incorrectly certified safe")
	}
}

func TestCrossHostDiscoveredServiceRecoveryUsesSameBoundReceipt(t *testing.T) {
	f, task := crossFixture(t)
	var output strings.Builder
	if e := RunDiscoveredService(context.Background(), f, task, &output, "broker.service"); e != nil {
		t.Fatal(e)
	}
	p := map[string]string{}
	for k, v := range task.Parameters {
		p[k] = v
	}
	p["operation"] = "ROLLBACK"
	p["recovery_task_id"] = task.TaskID
	p["recovery_work"] = f.work
	undo := &api.Task{Parameters: p}
	before := len(f.calls)
	if e := RunDiscoveredService(context.Background(), f, undo, &output, "different.service"); e == nil {
		t.Fatal("changed discovered binding accepted")
	}
	if len(f.calls) != before {
		t.Fatal("changed discovered service was mutated")
	}
	if e := RunDiscoveredService(context.Background(), f, undo, &output, "broker.service"); e != nil {
		t.Fatal(e)
	}
	if !strings.Contains(output.String(), "JAVA_CROSS_ROLLBACK_VERIFIED "+task.TaskID) {
		t.Fatal("external recovery did not verify")
	}
}
