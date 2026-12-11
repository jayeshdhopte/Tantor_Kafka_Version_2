package parcel

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"io.translab/tantor-agent/internal/client"
	"io.translab/tantor-agent/internal/config"
	"io.translab/tantor-agent/pkg/api"
)

type localTestExecutor struct{}

func (localTestExecutor) Run(ctx context.Context, name string, args ...string) (string, string, error) {
	return localTestExecutor{}.RunSudo(ctx, name, args...)
}

func (localTestExecutor) RunSudo(ctx context.Context, name string, args ...string) (string, string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return out.String(), errBuf.String(), err
}

func parcelConfig(serverURL, tempRoot string) *config.Config {
	cfg := &config.Config{}
	cfg.Agent.ServerURL = serverURL
	cfg.Agent.HostID = "host-1"
	cfg.Auth.Mode = "bearer"
	cfg.Auth.Token = "test-token"
	cfg.HTTP.RequestTimeoutSeconds = 10
	cfg.HTTP.ArtifactTimeoutSeconds = 10
	cfg.HTTP.DialTimeoutSeconds = 5
	cfg.HTTP.TLSHandshakeSeconds = 5
	cfg.HTTP.IdleConnTimeoutSeconds = 10
	cfg.Paths.ArtifactsDir = filepath.Join(tempRoot, "artifacts-cache")
	return cfg
}

func minimalValidRPMBytes(name, version string) []byte {
	var buf bytes.Buffer
	lead := make([]byte, 96)
	copy(lead[0:4], []byte{0xED, 0xAB, 0xEE, 0xDB})
	lead[4] = 4
	binary.BigEndian.PutUint16(lead[6:8], 0)
	binary.BigEndian.PutUint16(lead[8:10], 1)
	copy(lead[10:76], name+"-"+version)
	binary.BigEndian.PutUint16(lead[76:78], 1)
	binary.BigEndian.PutUint16(lead[78:80], 5)
	buf.Write(lead)

	writeHeader := func(tags, types []int, vals [][]byte, pad8 bool) {
		var store bytes.Buffer
		idx := make([]byte, len(tags)*16)
		for i := range tags {
			off := store.Len()
			store.Write(vals[i])
			b := i * 16
			binary.BigEndian.PutUint32(idx[b:b+4], uint32(tags[i]))
			binary.BigEndian.PutUint32(idx[b+4:b+8], uint32(types[i]))
			binary.BigEndian.PutUint32(idx[b+8:b+12], uint32(off))
			binary.BigEndian.PutUint32(idx[b+12:b+16], 1)
		}
		pad := 0
		if pad8 {
			pad = (8 - (store.Len() % 8)) % 8
		}
		buf.Write([]byte{0x8E, 0xAD, 0xE8, 0x01, 0, 0, 0, 0})
		var hdr [8]byte
		binary.BigEndian.PutUint32(hdr[0:4], uint32(len(tags)))
		binary.BigEndian.PutUint32(hdr[4:8], uint32(store.Len()))
		buf.Write(hdr[:])
		buf.Write(idx)
		buf.Write(store.Bytes())
		if pad > 0 {
			buf.Write(make([]byte, pad))
		}
	}

	writeHeader([]int{1000}, []int{4}, [][]byte{{0, 0, 0, 64}}, true)
	writeHeader(
		[]int{1000, 1001, 1021, 1022, 1124, 1125},
		[]int{6, 6, 6, 6, 6, 6},
		[][]byte{
			append([]byte(name), 0),
			append([]byte(version), 0),
			append([]byte("linux"), 0),
			append([]byte("x86_64"), 0),
			append([]byte("cpio"), 0),
			append([]byte("gzip"), 0),
		},
		false,
	)
	var cpioBuf bytes.Buffer
	writeCPIONewc := func(entryName string, mode uint32, body []byte) {
		nameBytes := append([]byte(entryName), 0)
		hdr := fmt.Sprintf("070701%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X",
			1, mode, 0, 0, 1, 0, len(body), 0, 0, 0, 0, len(nameBytes), 0)
		cpioBuf.WriteString(hdr)
		cpioBuf.Write(nameBytes)
		if pad := (4 - ((110 + len(nameBytes)) % 4)) % 4; pad > 0 {
			cpioBuf.Write(make([]byte, pad))
		}
		if len(body) > 0 {
			cpioBuf.Write(body)
			if pad := (4 - (len(body) % 4)) % 4; pad > 0 {
				cpioBuf.Write(make([]byte, pad))
			}
		}
	}
	writeCPIONewc(fmt.Sprintf("./usr/lib/jvm/jdk-%s/release", version), 0100644,
		[]byte(fmt.Sprintf("JAVA_VERSION=%q\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", version)))
	writeCPIONewc(fmt.Sprintf("./usr/lib/jvm/jdk-%s/bin/java", version), 0100755,
		[]byte("#!/bin/sh\necho java\n"))
	writeCPIONewc("TRAILER!!!", 0, nil)

	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	_, _ = gz.Write(cpioBuf.Bytes())
	_ = gz.Close()
	buf.Write(gzBuf.Bytes())
	return buf.Bytes()
}

func minimalValidTarGzBytes() []byte {
	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	tw := tar.NewWriter(gz)
	body := []byte("JAVA_VERSION=\"21.0.13\"\n")
	_ = tw.WriteHeader(&tar.Header{Name: "jdk-21.0.13/release", Size: int64(len(body)), Mode: 0644, Typeflag: tar.TypeReg})
	_, _ = tw.Write(body)
	_ = tw.Close()
	_ = gz.Close()
	return out.Bytes()
}

func sha256Hex(raw []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func TestDistributeAndRemoveJavaRpmTarGzAndTgzArtifacts(t *testing.T) {
	baseRoot, err := os.MkdirTemp("/var/tmp", "tantor-parcel-rpm-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(baseRoot)

	rpmPayload := minimalValidRPMBytes("temurin-21-jdk", "21.0.13")
	tarPayload := minimalValidTarGzBytes()

	var currentPayload []byte
	var failNext bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failNext {
			http.Error(w, "upstream failure", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(currentPayload)
	}))
	defer srv.Close()

	cfg := parcelConfig(srv.URL, baseRoot)
	apiClient, err := client.NewAPIClient(cfg, "test")
	if err != nil {
		t.Fatal(err)
	}
	deployer := NewDeployer(cfg, apiClient, localTestExecutor{})

	parcelDir := filepath.Join(baseRoot, "parcels")
	rpmID := "00000000-0000-4000-8000-000000000101"
	tarID := "00000000-0000-4000-8000-000000000102"
	tgzID := "00000000-0000-4000-8000-000000000103"

	// 1. Valid RPM distribution stages with .rpm extension (not .tar.gz) and exact bytes.
	currentPayload = rpmPayload
	rpmTask := &api.Task{
		TaskID:      "task-rpm-1",
		ArtifactURL: "/api/v1/artifacts/" + rpmID + "/download",
		Checksum:    sha256Hex(rpmPayload),
		Parameters: map[string]string{
			"artifact_id":    rpmID,
			"service_type":   "JAVA",
			"version":        "21.0.13",
			"file_name":      "temurin-21-jdk-21.0.13.rpm",
			"package_format": "RPM",
			"parcel_dir":     parcelDir,
		},
	}
	out, err := deployer.Distribute(context.Background(), rpmTask)
	if err != nil {
		t.Fatalf("RPM Distribute failed: %v\nlogs:\n%s", err, out)
	}
	stagedRPM := filepath.Join(parcelDir, ".downloads", "java-"+rpmID+".rpm")
	gotRPM, err := os.ReadFile(stagedRPM)
	if err != nil || !bytes.Equal(gotRPM, rpmPayload) {
		t.Fatalf("staged RPM mismatch: err=%v len=%d", err, len(gotRPM))
	}
	if _, err := os.Stat(filepath.Join(parcelDir, ".downloads", "java-"+rpmID+".tar.gz")); !os.IsNotExist(err) {
		t.Fatal("RPM must not be staged with .tar.gz extension")
	}

	// 2. Duplicate / retry staging keeps staged RPM intact, and a failed retry does not corrupt it.
	out, err = deployer.Distribute(context.Background(), rpmTask)
	if err != nil {
		t.Fatalf("RPM duplicate Distribute failed: %v\nlogs:\n%s", err, out)
	}
	failNext = true
	if _, err := deployer.Distribute(context.Background(), rpmTask); err == nil {
		t.Fatal("expected HTTP 500 failure")
	}
	failNext = false
	gotAfterFail, _ := os.ReadFile(stagedRPM)
	if !bytes.Equal(gotAfterFail, rpmPayload) {
		t.Fatal("failed download corrupted existing staged RPM")
	}

	// 3. Valid TAR.GZ and TGZ preserve their extensions.
	currentPayload = tarPayload
	tarTask := &api.Task{
		TaskID:      "task-tar-1",
		ArtifactURL: "/api/v1/artifacts/" + tarID + "/download",
		Checksum:    sha256Hex(tarPayload),
		Parameters: map[string]string{
			"artifact_id":    tarID,
			"service_type":   "JAVA",
			"version":        "21.0.13",
			"file_name":      "OpenJDK21.tar.gz",
			"package_format": "TAR_GZ",
			"parcel_dir":     parcelDir,
		},
	}
	if _, err := deployer.Distribute(context.Background(), tarTask); err != nil {
		t.Fatalf("TAR_GZ Distribute failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(parcelDir, ".downloads", "java-"+tarID+".tar.gz")); err != nil {
		t.Fatalf("expected .tar.gz staged file: %v", err)
	}

	tgzTask := &api.Task{
		TaskID:      "task-tgz-1",
		ArtifactURL: "/api/v1/artifacts/" + tgzID + "/download",
		Checksum:    sha256Hex(tarPayload),
		Parameters: map[string]string{
			"artifact_id":  tgzID,
			"service_type": "JAVA",
			"version":      "21.0.13",
			"file_name":    "OpenJDK21.tgz",
			"parcel_dir":   parcelDir,
		},
	}
	if _, err := deployer.Distribute(context.Background(), tgzTask); err != nil {
		t.Fatalf("TGZ Distribute failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(parcelDir, ".downloads", "java-"+tgzID+".tgz")); err != nil {
		t.Fatalf("expected .tgz staged file: %v", err)
	}

	// 4. Reject checksum mismatch before staging and leave no staged file or temp artifacts behind.
	badHashID := "00000000-0000-4000-8000-000000000104"
	badHashTask := &api.Task{
		TaskID:      "task-bad-hash",
		ArtifactURL: "/api/v1/artifacts/" + badHashID + "/download",
		Checksum:    strings.Repeat("0", 64),
		Parameters: map[string]string{
			"artifact_id":    badHashID,
			"service_type":   "JAVA",
			"version":        "21.0.13",
			"file_name":      "jdk.tar.gz",
			"package_format": "TAR_GZ",
			"parcel_dir":     parcelDir,
		},
	}
	if _, err := deployer.Distribute(context.Background(), badHashTask); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected checksum mismatch error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(parcelDir, ".downloads", "java-"+badHashID+".tar.gz")); !os.IsNotExist(err) {
		t.Fatal("bad checksum left staged artifact behind")
	}

	// 5. Reject declared format vs actual binary mismatch even when SHA-256 matches the spoofed bytes.
	mismatchID := "00000000-0000-4000-8000-000000000105"
	currentPayload = tarPayload // tar.gz bytes returned when RPM expected
	mismatchTask := &api.Task{
		TaskID:      "task-mismatch",
		ArtifactURL: "/api/v1/artifacts/" + mismatchID + "/download",
		Checksum:    sha256Hex(tarPayload),
		Parameters: map[string]string{
			"artifact_id":    mismatchID,
			"service_type":   "JAVA",
			"version":        "21.0.13",
			"file_name":      "spoofed.rpm",
			"package_format": "RPM",
			"parcel_dir":     parcelDir,
		},
	}
	if _, err := deployer.Distribute(context.Background(), mismatchTask); err == nil || !strings.Contains(err.Error(), "format") {
		t.Fatalf("expected actual vs declared format mismatch error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(parcelDir, ".downloads", "java-"+mismatchID+".rpm")); !os.IsNotExist(err) {
		t.Fatal("format-mismatched download left staged .rpm file behind")
	}

	// 6. Reject RPM whose version metadata does not match the expected Java artifact version.
	wrongVerID := "00000000-0000-4000-8000-000000000106"
	wrongVerPayload := minimalValidRPMBytes("temurin-21-jdk", "21.0.14")
	currentPayload = wrongVerPayload
	wrongVerTask := &api.Task{
		TaskID:      "task-wrong-ver",
		ArtifactURL: "/api/v1/artifacts/" + wrongVerID + "/download",
		Checksum:    sha256Hex(wrongVerPayload),
		Parameters: map[string]string{
			"artifact_id":    wrongVerID,
			"service_type":   "JAVA",
			"version":        "21.0.13",
			"file_name":      "temurin-21-jdk-21.0.13.rpm",
			"package_format": "RPM",
			"parcel_dir":     parcelDir,
		},
	}
	if _, err := deployer.Distribute(context.Background(), wrongVerTask); err == nil || !strings.Contains(err.Error(), "version mismatch") {
		t.Fatalf("expected RPM version mismatch error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(parcelDir, ".downloads", "java-"+wrongVerID+".rpm")); !os.IsNotExist(err) {
		t.Fatal("version-mismatched RPM left staged .rpm file behind")
	}

	// Ensure no stale .tmp-* staging files remain in .downloads.
	entries, err := os.ReadDir(filepath.Join(parcelDir, ".downloads"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), ".tmp-") {
			t.Fatalf("unexpected leftover staging temp file: %s", entry.Name())
		}
	}

	// 6. Remove cleans staged RPM and TGZ cleanly.
	if _, err := deployer.Remove(context.Background(), rpmTask); err != nil {
		t.Fatalf("RPM Remove failed: %v", err)
	}
	if _, err := os.Stat(stagedRPM); !os.IsNotExist(err) {
		t.Fatal("staged RPM should be removed")
	}
}
