// Package addnodereadiness exposes observation-only checks to the external agent.
// Deployment, formatting and service commands are deliberately not exported.
package addnodereadiness

import (
	"context"
	"encoding/json"
	"fmt"
	"io.translab/tantor-agent/internal/deploy/readiness"
	"io.translab/tantor-agent/internal/executor"
	"net"
	"strconv"
	"time"
)

func Run(ctx context.Context, command, raw, hostID string) (json.RawMessage, error) {
	if len(raw) > 65536 {
		return nil, fmt.Errorf("inspection request exceeds limit")
	}
	switch command {
	case "INSPECT":
		request, err := readiness.Validate(raw, hostID)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithDeadline(ctx, request.ExpiresAt)
		defer cancel()
		return json.Marshal(readiness.Inspect(ctx, request, hostID, executor.New(executor.Options{PrivilegeMode: "direct"})))
	case "CHECK_PORTS":
		return checkPorts(ctx, raw, hostID)
	case "PROBE":
		if err := readiness.Probe(ctx, raw, hostID); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"status":"PASS"}`), nil
	default:
		return nil, fmt.Errorf("unsupported read-only inspection command")
	}
}

// StagePackage prepares an approved artifact in the candidate cache.
func StagePackage(ctx context.Context, raw, hostID string, download func(string, string) (string, error)) error {
	return readiness.StagePackage(ctx, raw, hostID, download)
}

func checkPorts(ctx context.Context, raw, hostID string) (json.RawMessage, error) {
	var request struct {
		HostID    string    `json:"hostId"`
		Ports     []int     `json:"ports"`
		ExpiresAt time.Time `json:"expiresAt"`
	}
	if json.Unmarshal([]byte(raw), &request) != nil || request.HostID != hostID ||
		len(request.Ports) == 0 || len(request.Ports) > 4 || !request.ExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("invalid port check request")
	}
	ctx, cancel := context.WithDeadline(ctx, request.ExpiresAt)
	defer cancel()
	unavailable := make([]int, 0, len(request.Ports))
	seen := make(map[int]bool, len(request.Ports))
	var config net.ListenConfig
	for _, port := range request.Ports {
		if port < 1 || port > 65535 || seen[port] {
			return nil, fmt.Errorf("invalid port")
		}
		seen[port] = true
		listener, err := config.Listen(ctx, "tcp", net.JoinHostPort("", strconv.Itoa(port)))
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			unavailable = append(unavailable, port)
		} else {
			_ = listener.Close()
		}
	}
	return json.Marshal(map[string][]int{"unavailablePorts": unavailable})
}
