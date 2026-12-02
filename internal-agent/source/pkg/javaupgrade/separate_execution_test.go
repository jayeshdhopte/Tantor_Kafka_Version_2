package javaupgrade

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io.translab/tantor-agent/pkg/api"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// No systemctl, Java executable, or Java symlink is touched by this executor.
// The only real files are a tiny archive in a newly-created test directory.
type separateExecutor struct {
	work, current, pending string
	archive                []byte
	active                 map[string]bool
	calls                  []string
	failStart, unrelated   bool
	pinned                 map[string]string
	runtimeTarget          string
	failTargetHealth       bool
	cancelTarget           context.CancelFunc
	defaultVersion         string
	targetVersion          string
	originalVersion        string
	failRecovery           bool
	workRemoved            bool
}

func (f *separateExecutor) Run(_ context.Context, cmd string, args ...string) (string, string, error) {
	if cmd == "/usr/bin/java" {
		if f.defaultVersion != "" {
			return "openjdk " + f.defaultVersion, "", nil
		}
		return "openjdk 17.0.21", "", nil
	}
	if strings.HasSuffix(cmd, "/bin/java") {
		if cmd == "/old/bin/java" || strings.HasPrefix(cmd, "/original-") {
			if f.originalVersion != "" {
				return "openjdk " + f.originalVersion, "", nil
			}
			return "openjdk 17.0.21", "", nil
		}
		if f.targetVersion != "" {
			return "openjdk " + f.targetVersion, "", nil
		}
		return "openjdk 21.0.13", "", nil
	}
	if strings.HasSuffix(cmd, "kafka-topics.sh") {
		return "", "", nil
	}
	if strings.HasSuffix(cmd, "kafka-metadata-quorum.sh") {
		if f.failTargetHealth && f.runtimeTarget != "" {
			if f.cancelTarget != nil {
				f.cancelTarget()
			}
			return "", "", fmt.Errorf("injected target quorum failure")
		}
		return "LeaderId: 1\nCurrentVoters: [1]", "", nil
	}
	return "", "", fmt.Errorf("unexpected command %s", cmd)
}
func (f *separateExecutor) RunSudo(_ context.Context, cmd string, args ...string) (string, string, error) {
	switch cmd {
	case "systemctl":
		if args[0] == "daemon-reload" {
			return "", "", nil
		}
		unit := args[len(args)-1]
		if args[0] == "show" {
			switch args[1] {
			case "--property=LoadState":
				return "loaded", "", nil
			case "--property=ActiveState":
				if f.active[unit] {
					return "active", "", nil
				}
				return "inactive", "", nil
			case "--property=MainPID":
				if !f.active[unit] {
					return "0", "", nil
				}
				if unit == "broker.service" {
					return "101", "", nil
				}
				return "102", "", nil
			}
		}
		f.calls = append(f.calls, args[0]+" "+unit)
		if args[0] == "start" && f.failRecovery && f.current == "/old/bin/java" {
			return "", "", fmt.Errorf("injected recovery start failure")
		}
		if args[0] == "start" && unit == "broker.service" && f.failStart && (f.current != "/old/bin/java" || f.runtimeTarget != "") {
			f.failStart = false
			return "", "", fmt.Errorf("injected target start failure")
		}
		f.active[unit] = args[0] == "start"
		return "", "", nil
	case "ps":
		text := ""
		if f.active["broker.service"] {
			text += "101 java\n"
		}
		if f.active["controller.service"] {
			text += "102 java\n"
		}
		if f.active["kafka.service"] {
			text += "102 java\n"
		}
		if f.unrelated {
			text += "1734 java\n"
		}
		return text, "", nil
	case "readlink":
		if path := args[len(args)-1]; strings.HasPrefix(path, "/proc/") && f.pinned != nil {
			if f.runtimeTarget != "" {
				return filepath.Join(f.runtimeTarget, "bin", "java"), "", nil
			}
			return f.pinned[path], "", nil
		}
		return f.current, "", nil
	case "mktemp":
		if strings.HasPrefix(args[len(args)-1], "/usr/bin/") {
			return "/usr/bin/.tantor-java-TEST", "", nil
		}
		return f.work, "", nil
	case "install":
		if strings.HasPrefix(args[len(args)-1], "/etc/systemd/") {
			if strings.HasSuffix(args[len(args)-1], ".conf.env") {
				data, err := os.ReadFile(args[len(args)-2])
				if err != nil {
					return "", "", err
				}
				for _, line := range strings.Split(string(data), "\n") {
					if strings.HasPrefix(line, "JAVA_HOME=") {
						f.runtimeTarget = strings.TrimPrefix(line, "JAVA_HOME=")
					}
				}
			}
			return "", "", nil
		}
		return "", "", os.WriteFile(args[len(args)-1], f.archive, 0600)
	case "sha256sum":
		return fmt.Sprintf("%x  jdk.tar.gz", sha256.Sum256(f.archive)), "", nil
	case "ln":
		f.pending = args[len(args)-2]
		return "", "", nil
	case "mv":
		f.current = f.pending
		return "", "", nil
	case "rm":
		if args[len(args)-1] == f.work {
			f.workRemoved = true
		}
		if strings.HasSuffix(args[len(args)-1], ".conf.env") {
			f.runtimeTarget = ""
		}
		return "", "", nil
	case "chmod", "mkdir", "tar":
		return "", "", nil
	}
	return "", "", fmt.Errorf("unexpected privileged command %s %v", cmd, args)
}

func TestControllerPrecheckFailureDoesNotStopServicesOrSwitchJava(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux task")
	}
	f := &separateExecutor{current: "/old/bin/java", active: map[string]bool{"broker.service": true, "controller.service": true}}
	encoded, _ := json.Marshal(pair())
	task := &api.Task{Checksum: strings.Repeat("a", 64), Parameters: map[string]string{
		"artifact_id": "00000000-0000-4000-8000-000000000001", "target_version": "21.0.13", "parcel_dir": "/srv/tantor/parcels", "service_name": "broker", "separate_services": string(encoded),
	}}
	var logs strings.Builder
	err := Run(context.Background(), failingControllerProbe{f}, task, &logs)
	if err == nil || !strings.Contains(err.Error(), "pre-upgrade health for controller.service") || !strings.Contains(err.Error(), "Connection refused") {
		t.Fatalf("unexpected failure: %v", err)
	}
	if len(f.calls) != 0 || f.current != "/old/bin/java" || !f.active["broker.service"] || !f.active["controller.service"] {
		t.Fatal("precheck failure mutated services or Java")
	}
}

func TestUpgradePolicyChecksActualKafkaRuntimeBeforeMutation(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux task")
	}
	for _, versions := range [][2]string{{"25.0.5", "21.0.13"}, {"17.0.21", "25.0.5"}} {
		f := &separateExecutor{current: "/old/bin/java", originalVersion: versions[0], active: map[string]bool{"broker.service": true}}
		task := &api.Task{Checksum: strings.Repeat("a", 64), Parameters: map[string]string{
			"artifact_id": "00000000-0000-4000-8000-000000000001", "target_version": versions[1], "parcel_dir": "/srv/tantor/parcels",
			"service_name": "broker", "service_role": "broker", "kafka_home": "/opt/kafka", "health_endpoint": "127.0.0.1:9092",
		}}
		var logs strings.Builder
		err := Run(context.Background(), f, task, &logs)
		if err == nil || !strings.Contains(err.Error(), "unsupported Java upgrade for broker.service") || len(f.calls) != 0 || !f.active["broker.service"] || f.current != "/old/bin/java" {
			t.Fatalf("unsafe Kafka runtime transition was not rejected before changes: %v %v", err, f.calls)
		}
	}
}

func TestSeparateUpgradeExecutionAndRecovery(t *testing.T) {
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		t.Skip("Linux isolated archive fixture requires root")
	}
	for _, tc := range []struct {
		name                        string
		controller, fail, unrelated bool
	}{
		{"both services", true, false, false}, {"controller originally stopped", false, false, false},
		{"target startup failure restores both", true, true, false}, {"shared host service-only upgrade", true, false, true},
		{"shared host startup rollback", true, true, true},
		{"shared host health rollback", true, false, true},
		{"combined service shared host", false, false, true},
		{"broker only shared host", false, false, true},
		{"controller only shared host", false, false, true},
		{"combined service regression", false, false, false},
		{"broker only", false, false, false}, {"controller only", false, false, false},
		{"pinned services upgrade", true, false, false},
		{"pinned services rollback", true, true, false},
		{"pinned services health failure rollback", true, false, false},
		{"pinned services default already target", true, false, false},
		{"pinned services rollback unverified", true, true, false},
		{"four-part patch upgrade", true, false, false},
		{"four-part patch rollback", true, true, false},
		{"shared host different system Java", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version := "21.0.13"
			if strings.HasPrefix(tc.name, "four-part patch") {
				version = "17.0.21.1"
			}
			work, err := os.MkdirTemp("/usr/lib/jvm", ".tantor-java-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(work) })
			var buffer bytes.Buffer
			gz := gzip.NewWriter(&buffer)
			tw := tar.NewWriter(gz)
			arch := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH]
			for _, file := range []struct {
				name, body string
				mode       int64
			}{
				{"jdk/release", fmt.Sprintf("JAVA_VERSION=\"%s\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"%s\"\n", version, arch), 0644},
				{"jdk/bin/java", "fixture", 0755},
			} {
				if err := tw.WriteHeader(&tar.Header{Name: file.name, Mode: file.mode, Size: int64(len(file.body)), Typeflag: tar.TypeReg}); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write([]byte(file.body)); err != nil {
					t.Fatal(err)
				}
			}
			_ = tw.Close()
			_ = gz.Close()
			f := &separateExecutor{work: work, current: "/old/bin/java", archive: buffer.Bytes(), active: map[string]bool{"broker.service": true, "controller.service": tc.controller}, failStart: tc.fail, unrelated: tc.unrelated}
			f.targetVersion = version
			if tc.name == "shared host different system Java" {
				f.defaultVersion = "25.0.5"
			}
			if InspectArchive(filepath.Join(work, "nonexistent"), version) == nil {
				t.Fatal("missing archive accepted")
			}
			archivePath := filepath.Join(work, "fixture.tar.gz")
			if err := os.WriteFile(archivePath, f.archive, 0600); err != nil {
				t.Fatal(err)
			}
			if err := InspectArchive(archivePath, version+".9"); err == nil {
				t.Fatal("mislabeled archive accepted")
			}
			if strings.HasPrefix(tc.name, "pinned services") || tc.unrelated {
				f.pinned = map[string]string{"/proc/101/exe": "/original-broker-jdk/bin/java", "/proc/102/exe": "/original-controller-jdk/bin/java"}
			}
			f.failRecovery = tc.name == "pinned services rollback unverified"
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.name == "pinned services default already target" {
				f.defaultVersion = "21.0.13"
			}
			healthFailure := tc.name == "pinned services health failure rollback" || tc.name == "shared host health rollback"
			if healthFailure {
				f.failTargetHealth, f.cancelTarget = true, cancel
			}
			encoded, _ := json.Marshal(pair())
			task := &api.Task{Checksum: fmt.Sprintf("%x", sha256.Sum256(f.archive)), Parameters: map[string]string{
				"artifact_id": "00000000-0000-4000-8000-000000000001", "target_version": version, "parcel_dir": "/srv/tantor/parcels", "service_name": "broker", "service_role": "broker", "kafka_home": "/opt/kafka", "health_endpoint": "127.0.0.1:9092", "separate_services": string(encoded),
			}}
			combined := strings.HasPrefix(tc.name, "combined service")
			if combined {
				f.active = map[string]bool{"kafka.service": true}
				delete(task.Parameters, "separate_services")
				task.Parameters["service_name"] = "kafka"
				task.Parameters["service_role"] = "broker_controller"
			}
			standalone := strings.HasPrefix(tc.name, "broker only") || strings.HasPrefix(tc.name, "controller only")
			standaloneUnit := "broker.service"
			if standalone {
				role := "broker"
				if strings.HasPrefix(tc.name, "controller only") {
					role = "controller"
					standaloneUnit = "controller.service"
				}
				f.active = map[string]bool{standaloneUnit: true}
				delete(task.Parameters, "separate_services")
				task.Parameters["service_name"] = role
				task.Parameters["service_role"] = role
			}
			var log strings.Builder
			err = Run(ctx, f, task, &log)
			if f.failRecovery {
				if err == nil || !strings.Contains(err.Error(), "recovery requires review") || f.workRemoved || strings.Contains(log.String(), "Restored previous Java default") {
					t.Fatalf("unverified rollback must retain JDK and report failure: %v %s", err, log.String())
				}
				return
			}
			if tc.unrelated {
				if f.current != "/old/bin/java" || f.pending != "" || !strings.Contains(log.String(), "preserving the system Java default") {
					t.Fatalf("shared host default must remain untouched: %v %s", err, log.String())
				}
			}
			if tc.fail || healthFailure {
				if err == nil || f.current != "/old/bin/java" || !strings.Contains(log.String(), "Restored previous") {
					t.Fatalf("failed recovery: %v %s %v", err, log.String(), f.calls)
				}
				if f.pinned != nil && (!strings.Contains(log.String(), "Verified restored JVM and Kafka health for broker.service: /original-broker-jdk/bin/java") || !strings.Contains(log.String(), "Verified restored JVM and Kafka health for controller.service: /original-controller-jdk/bin/java")) {
					t.Fatalf("rollback did not verify each original pinned runtime: %s", log.String())
				}
			} else if err != nil || (!tc.unrelated && f.current != filepath.Join(work, "jdk", "bin", "java")) || f.runtimeTarget != filepath.Join(work, "jdk") {
				t.Fatalf("upgrade failed: %v %s", err, log.String())
			}
			if standalone && !f.active[standaloneUnit] || combined && !f.active["kafka.service"] || !standalone && !combined && (!f.active["broker.service"] || f.active["controller.service"] != tc.controller) {
				t.Fatal("original service states were not preserved")
			}
			if !tc.fail && !healthFailure {
				want := []string{"stop broker.service", "start broker.service"}
				if combined {
					want = []string{"stop kafka.service", "start kafka.service"}
				}
				if standalone {
					want = []string{"stop " + standaloneUnit, "start " + standaloneUnit}
				}
				if tc.controller {
					want = []string{"stop broker.service", "stop controller.service", "start controller.service", "start broker.service"}
				}
				if !reflect.DeepEqual(f.calls, want) {
					t.Fatalf("wrong service order: %v", f.calls)
				}
			}
		})
	}
}
