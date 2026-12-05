package readiness

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"io.translab/tantor-agent/internal/deploy/layout"
)

func TestPrecheckUsesStorageForSelectedRoles(t *testing.T) {
	r := Request{LogPath: "/data/broker-logs", DeploymentSettings: &layout.Settings{
		ControllerDataPaths: []string{"/data/controller-data"}, ControllerMetadataPath: "/data/controller-metadata",
		ControllerLogPath: "/data/controller-logs",
	}}
	broker := []string{"/data/broker-data"}
	controller := []string{"/data/controller-data", "/data/controller-metadata"}
	for _, tc := range []struct {
		role       string
		data, logs []string
	}{
		{"", broker, []string{"/data/broker-logs"}},
		{"controller", controller, []string{"/data/controller-logs"}},
		{"separate", append(slices.Clone(broker), controller...), []string{"/data/broker-logs", "/data/controller-logs"}},
	} {
		r.StorageRole = tc.role
		data, logs := r.selectedStorage(broker)
		if !slices.Equal(data, tc.data) || !slices.Equal(logs, tc.logs) {
			t.Fatalf("role %q checked data %v and logs %v", tc.role, data, logs)
		}
	}
}

func TestControllerPortCheckIgnoresTheBrokerListener(t *testing.T) {
	broker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	_, brokerPort, err := net.SplitHostPort(broker.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	r := Request{StorageRole: "controller", HostIP: "127.0.0.1", BrokerPort: brokerPort, Ports: []string{"0"}}
	for _, tc := range []struct{ port, status string }{{"0", "PASS"}, {brokerPort, "FAIL"}} {
		r.Ports = []string{tc.port}
		report := Inspect(context.Background(), r, "candidate", &readOnlyExecutor{})
		for _, check := range report.Checks {
			if check.Code == "B05" && check.Status != tc.status {
				t.Fatalf("port %s returned %s, want %s", tc.port, check.Status, tc.status)
			}
		}
	}
}

type readOnlyExecutor struct{ commands []string }

func (e *readOnlyExecutor) Run(_ context.Context, cmd string, args ...string) (string, string, error) {
	e.commands = append(e.commands, cmd+" "+strings.Join(args, " "))
	return "observed", "", fmt.Errorf("unavailable measurement")
}
func (e *readOnlyExecutor) RunSudo(context.Context, string, ...string) (string, string, error) {
	panic("privileged mutation path used by readiness")
}
func TestMissingMeasurementsRemainBlockedAndNoMutationCommands(t *testing.T) {
	dir := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
	_ = listener.Close()
	exec := &readOnlyExecutor{}
	r := Request{HostIP: "127.0.0.1", BrokerPort: port, Ports: []string{port}, DataPaths: []string{filepath.Join(dir, "new-data")}, RuntimeUser: "kafka", MinAvailableMemoryMb: 4096, MinDiskGb: 20, MinInodes: 10000}
	report := Inspect(context.Background(), r, "candidate", exec)
	if len(report.Checks) != len(codes) {
		t.Fatal("incomplete contract")
	}
	for _, check := range report.Checks {
		if check.Code == "B06" && check.Status != "UNKNOWN" {
			t.Fatal("missing client-origin evidence passed")
		}
	}
	if _, err := os.Stat(r.DataPaths[0]); !os.IsNotExist(err) {
		t.Fatal("inspection created storage")
	}
	for _, cmd := range exec.commands {
		for _, bad := range []string{"mkdir ", "rm ", "chmod ", "systemctl stop", "systemctl start", "kafka-storage", "add-controller"} {
			if strings.Contains(cmd, bad) {
				t.Fatalf("mutation command: %s", cmd)
			}
		}
	}
}

type sizingExecutor struct {
	readOnlyExecutor
	resources string
}

func (e *sizingExecutor) Run(ctx context.Context, cmd string, args ...string) (string, string, error) {
	if cmd == "bash" && len(args) > 1 {
		switch {
		case strings.Contains(args[1], "MemAvailableKiB="):
			return e.resources, "", nil
		case strings.Contains(args[1], "findmnt"):
			return "Writable persistent mount", "", nil
		}
	}
	return e.readOnlyExecutor.Run(ctx, cmd, args...)
}

func TestBrokerSizingUsesMeasuredAvailableMemory(t *testing.T) {
	for _, tc := range []struct {
		name, heap, resources, want string
	}{
		{"usable heap above policy floor", "3G", "MemAvailableKiB=8388608 load1=0 cpus=4", "PASS"},
		{"insufficient available memory", "3G", "MemAvailableKiB=4194304 load1=0 cpus=4", "FAIL"},
		{"missing memory measurement", "3G", "", "UNKNOWN"},
		{"invalid heap", "0G", "MemAvailableKiB=8388608 load1=0 cpus=4", "FAIL"},
		{"overflowing heap", "9999999999999999999G", "MemAvailableKiB=8388608 load1=0 cpus=4", "FAIL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Request{HostIP: "127.0.0.1", BrokerPort: "0", Ports: []string{"0"}, DataPaths: []string{filepath.Join(t.TempDir(), "data")},
				RuntimeUser: "kafka", HeapXmx: tc.heap, MinAvailableMemoryMb: 4096, MinDiskGb: 20, MinInodes: 10000}
			report := Inspect(context.Background(), r, "candidate", &sizingExecutor{resources: tc.resources})
			for _, check := range report.Checks {
				if check.Code == "B03" {
					if check.Status != tc.want {
						t.Fatalf("broker sizing status = %s, want %s", check.Status, tc.want)
					}
					return
				}
			}
			t.Fatal("broker sizing check missing")
		})
	}
}

func TestStorageRejectsAnyExistingData(t *testing.T) {
	dir := t.TempDir()
	if err := emptyStorage(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "meta.properties"), []byte("cluster.id=foreign"), 0600); err != nil {
		t.Fatal(err)
	}
	if emptyStorage(dir) == nil {
		t.Fatal("foreign storage accepted")
	}
	data, _ := os.ReadFile(filepath.Join(dir, "meta.properties"))
	if string(data) != "cluster.id=foreign" {
		t.Fatal("storage changed")
	}
}
func TestCatalogParcelCacheTakesPrecedenceOverLegacySameVersionArchive(t *testing.T) {
	root := t.TempDir()
	parcel := filepath.Join(root, "parcel")
	installed := filepath.Join(root, "installed")
	for _, dir := range []string{parcel, installed} {
		if err := os.MkdirAll(filepath.Join(dir, ".downloads"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ".downloads", "parcel_kafka_4.3.0.tgz"), []byte(dir), 0600); err != nil {
			t.Fatal(err)
		}
	}
	got := findArchive(Request{KafkaVersion: "4.3.0", InstallPath: installed, ParcelDir: parcel})
	if got != filepath.Join(parcel, ".downloads", "parcel_kafka_4.3.0.tgz") {
		t.Fatal("legacy cache shadowed the catalog-bound parcel")
	}
}
func TestNonceProbeRequiresExpectedIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	token := "12345678-1234-1234-1234-123456789012"
	session, err := listenProbe(ctx, "127.0.0.1:0", []PeerProbe{{HostID: "peer", SourceIP: "127.0.0.1", Roles: "BROKER,CLIENT", Token: token}})
	if err != nil {
		t.Fatal(err)
	}
	defer session.listener.Close()
	address := session.listener.Addr().(*net.TCPAddr)
	raw, _ := json.Marshal(ProbeRequest{HostID: "peer", TargetIP: "127.0.0.1", TargetPort: fmt.Sprint(address.Port), Token: token, ExpiresAt: time.Now().Add(time.Second)})
	if err := Probe(ctx, string(raw), "peer"); err != nil {
		t.Fatal(err)
	}
	if session.count("BROKER") != 1 || session.count("CLIENT") != 1 || session.count("CONTROLLER") != 0 {
		t.Fatal("incorrect probe evidence")
	}
	if err := Probe(ctx, string(raw), "other-host"); err == nil {
		t.Fatal("wrong source identity accepted")
	}
}
func TestValidationRejectsExpiredOrInjectedRequest(t *testing.T) {
	r := Request{SchemaVersion: "add-node/v1", HostID: "candidate", HostIP: "127.0.0.1", ContextHash: strings.Repeat("a", 64), ContextStartedAt: time.Now(), ExpiresAt: time.Now().Add(time.Minute), KafkaVersion: "4.1.2", RuntimeUser: "kafka;id", BrokerPort: "9092", LimitNofile: 1000, MinDiskGb: 1, MinInodes: 1, MinAvailableMemoryMb: 1}
	raw, _ := json.Marshal(r)
	if _, err := Validate(string(raw), "candidate"); err == nil {
		t.Fatal("injected runtime user accepted")
	}
	r.RuntimeUser = "kafka"
	r.ExpiresAt = time.Now().Add(-time.Second)
	raw, _ = json.Marshal(r)
	if _, err := Validate(string(raw), "candidate"); err == nil {
		t.Fatal("expired request accepted")
	}
}

func TestInstalledPayloadVerificationRejectsTamperingAndExtras(t *testing.T) {
	dir := t.TempDir()
	installed := filepath.Join(dir, "installed")
	if err := os.MkdirAll(filepath.Join(installed, "bin"), 0700); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, "approved.tgz")
	file, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(file)
	writer := tar.NewWriter(gz)
	payload := []byte("approved script bytes")
	if err := writer.WriteHeader(&tar.Header{Name: "kafka/bin/tool.sh", Size: int64(len(payload)), Mode: 0700}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(payload); err != nil {
		t.Fatal(err)
	}
	_ = writer.Close()
	_ = gz.Close()
	_ = file.Close()
	target := filepath.Join(installed, "bin", "tool.sh")
	if err := os.WriteFile(target, payload, 0700); err != nil {
		t.Fatal(err)
	}
	if err := verifyInstalledArchive(context.Background(), archive, installed); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(installed, "extra.jar"), []byte("unexpected"), 0600); err != nil {
		t.Fatal(err)
	}
	if verifyInstalledArchive(context.Background(), archive, installed) == nil {
		t.Fatal("extra executable payload accepted")
	}
	if err := os.Remove(filepath.Join(installed, "extra.jar")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("tampered"), 0700); err != nil {
		t.Fatal(err)
	}
	if verifyInstalledArchive(context.Background(), archive, installed) == nil {
		t.Fatal("tampered installed bytes accepted")
	}
}

func TestPeerProbeRecordsThroughputWithMatchingNonce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	token := "12345678-1234-1234-1234-123456789012"
	session, err := listenProbe(ctx, "127.0.0.1:0", []PeerProbe{{HostID: "broker", SourceIP: "127.0.0.1", Roles: "BROKER", Token: token}}, true)
	if err != nil {
		t.Fatal(err)
	}
	address := session.listener.Addr().(*net.TCPAddr)
	if _, measured := session.brokerThroughput(); measured {
		t.Fatal("incomplete evidence accepted before sampling")
	}
	raw, err := json.Marshal(ProbeRequest{HostID: "broker", TargetIP: "127.0.0.1", TargetPort: fmt.Sprint(address.Port),
		Token: token, ExpiresAt: time.Now().Add(3 * time.Second), MeasureThroughput: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := Probe(ctx, string(raw), "broker"); err != nil {
		t.Fatal(err)
	}
	if rate, measured := session.brokerThroughput(); !measured || rate <= 0 {
		t.Fatalf("missing or invalid broker sample: %v", rate)
	}
}

func TestDiskSampleCleansUpScratchFile(t *testing.T) {
	directory := t.TempDir()
	rate, err := sampleDevice(context.Background(), directory, make([]byte, 1024*1024))
	if err != nil || rate <= 0 {
		t.Fatalf("disk probe did not record a usable sample: %v, %v", rate, err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 0 {
		t.Fatalf("disk sample left scratch files: %v, %v", entries, err)
	}
}
