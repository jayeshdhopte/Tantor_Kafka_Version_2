package addnodereadiness

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"
)

func TestPublicFacadeRejectsMutationAndUnboundRequests(t *testing.T) {
	for _, command := range []string{"FORMAT", "START", "RESTART_SERVICE", "PATCH_KAFKA_CONFIG", "", "INSPECT", "PROBE"} {
		if _, err := Run(context.Background(), command, `{"hostId":"some-other-host"}`, "candidate"); err == nil {
			t.Fatalf("accepted %s", command)
		}
	}
}

func TestCheckPortsReportsListenerAvailability(t *testing.T) {
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	payload, err := json.Marshal(map[string]any{
		"hostId": "candidate", "ports": []int{port}, "expiresAt": time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), "CHECK_PORTS", string(payload), "different"); err == nil {
		t.Fatal("accepted port check for a different host")
	}
	check := func() []int {
		t.Helper()
		data, err := Run(context.Background(), "CHECK_PORTS", string(payload), "candidate")
		if err != nil {
			t.Fatal(err)
		}
		var result map[string][]int
		if err := json.Unmarshal(data, &result); err != nil {
			t.Fatal(err)
		}
		return result["unavailablePorts"]
	}
	if ports := check(); len(ports) != 1 || ports[0] != port {
		t.Fatalf("occupied port %d not reported: %v", port, ports)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if ports := check(); len(ports) != 0 {
		t.Fatalf("port %d still reported as occupied: %v", port, ports)
	}
}
