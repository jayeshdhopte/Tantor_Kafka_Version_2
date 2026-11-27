package readiness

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
	"testing"
	"time"
)

func TestStagePackageVerifiesAndReusesCandidateCache(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux parcel staging")
	}
	parcel, err := os.MkdirTemp("/var/tmp", "tantor-stage-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(parcel) })
	var content bytes.Buffer
	gz := gzip.NewWriter(&content)
	archive := tar.NewWriter(gz)
	for _, file := range []string{
		"bin/kafka-run-class.sh", "bin/kafka-server-start.sh", "bin/kafka-storage.sh",
		"bin/kafka-metadata-quorum.sh", "libs/kafka_2.13-4.3.0.jar", "libs/kafka-clients-4.3.0.jar",
	} {
		if err := archive.WriteHeader(&tar.Header{Name: "kafka/" + file, Mode: 0755, Size: 3}); err != nil {
			t.Fatal(err)
		}
		if _, err := archive.Write([]byte("ok!")); err != nil {
			t.Fatal(err)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	request := StageRequest{
		HostID: "candidate", ArtifactID: "5d235307-c3ca-4030-8080-47755cbcbc47", KafkaVersion: "4.3.0",
		Checksum: fmt.Sprintf("%x", sha256.Sum256(content.Bytes())), ParcelDir: parcel, ExpiresAt: time.Now().Add(time.Minute),
	}
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	downloads := 0
	download := func(id, destination string) (string, error) {
		downloads++
		if id != request.ArtifactID {
			return "", fmt.Errorf("unexpected package")
		}
		return request.Checksum, os.WriteFile(destination, content.Bytes(), 0600)
	}
	for i := 0; i < 2; i++ {
		if err := StagePackage(context.Background(), string(raw), request.HostID, download); err != nil {
			t.Fatal(err)
		}
	}
	if downloads != 1 {
		t.Fatalf("package requested %d times", downloads)
	}
	path := filepath.Join(parcel, "kafka", "4.3.0", "bin", "kafka-storage.sh")
	if err := os.WriteFile(path, []byte("drift"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := StagePackage(context.Background(), string(raw), request.HostID, download); err == nil {
		t.Fatal("staging unexpectedly replaced an existing mismatched runtime")
	}
	if current, err := os.ReadFile(path); err != nil || string(current) != "drift" {
		t.Fatalf("existing runtime was modified: %s, %v", current, err)
	}
}
