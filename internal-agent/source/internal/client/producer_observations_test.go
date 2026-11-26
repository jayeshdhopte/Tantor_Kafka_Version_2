package client

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestProducerRequestIdentityAndTopic(t *testing.T) {
	now := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	line := `2026-11-26T09:59:00Z DEBUG kafka.request.logger - Completed request:{"requestHeader":{"requestApiKey":0,"clientId":"checkout"},"request":{"topicData":[{"name":"orders"}]},"connection":"192.168.3.191:9092-192.168.3.174:54321-1-0"}`
	rows := parseProducerRequest(line, now)
	if len(rows) != 1 || rows[0].ClientIP != "192.168.3.174" || rows[0].Topic != "orders" || rows[0].ClientID != "checkout" {
		t.Fatalf("unexpected producer observation: %+v", rows)
	}
	if len(parseProducerRequest(line, now.Add(time.Hour))) != 0 {
		t.Fatal("stale request accepted")
	}
	if len(parseProducerRequest("INFO connection from 192.168.3.174", now)) != 0 {
		t.Fatal("socket inferred as producer")
	}
}

func TestProducerCollectorVerifiesClusterMetadata(t *testing.T) {
	dir := t.TempDir()
	meta := filepath.Join(dir, "meta.properties")
	log := filepath.Join(dir, "requests.log")
	if err := os.WriteFile(meta, []byte("cluster.id=cluster-a\n"), 0600); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	line := fmt.Sprintf(`%s DEBUG Completed request:{"requestHeader":{"requestApiKey":0,"clientId":"test"},"request":{"topicData":[{"topicId":"abcdefghijklmnopqrstuv"}]},"connection":"[::1]:9092-[::ffff:192.168.3.174]:54321-1"}`+"\n", now.Format(time.RFC3339Nano))
	if err := os.WriteFile(log, []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	source := producerSource{ID: "source", KafkaClusterID: "cluster-a"}
	report := collectProducers(source, producerLogFiles{Log: log, Metadata: meta}, now)
	if !report.Available || len(report.Producers) != 1 || report.Producers[0].ClientIP != "192.168.3.174" {
		t.Fatalf("unexpected report: %+v", report)
	}
	source.KafkaClusterID = "different-cluster"
	report = collectProducers(source, producerLogFiles{Log: log, Metadata: meta}, now)
	if report.Available || len(report.Producers) != 0 {
		t.Fatal("cross-cluster observations accepted")
	}
}
