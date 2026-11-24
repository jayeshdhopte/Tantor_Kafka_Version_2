package layout

import "testing"

func TestHeapEnvironment(t *testing.T) {
	if got := HeapEnvironment(nil, "broker", "1G"); got != "Environment=KAFKA_HEAP_OPTS=-Xmx1G" {
		t.Fatalf("legacy unit heap environment changed: %s", got)
	}
	settings := &Settings{BrokerHeapXms: "256M", ControllerHeapXms: "128M"}
	if got := HeapEnvironment(settings, "broker", "1G"); got != `Environment="KAFKA_HEAP_OPTS=-Xms256M -Xmx1G"` {
		t.Fatalf("broker heap environment = %s", got)
	}
	if got := HeapOptions(settings, "controller", "512M"); got != "-Xms128M -Xmx512M" {
		t.Fatalf("controller heap options = %s", got)
	}
}
