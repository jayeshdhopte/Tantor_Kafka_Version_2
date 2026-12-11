package javaupgrade

import (
	"context"
	"io.translab/tantor-agent/pkg/api"
	"strings"
	"testing"
)

func TestRPMExecutionRequiresDurableRecoveryBeforeHostAccess(t *testing.T) {
	for _, operation := range []string{""} {
		var output strings.Builder
		// Nil executor makes any attempt to inspect or mutate the host fail the test.
		task := &api.Task{Checksum: strings.Repeat("a", 64), Parameters: map[string]string{
			"artifact_id": "00000000-0000-4000-8000-000000000010", "target_version": "21.0.13",
			"parcel_dir": "/srv/apps/tantor/parcels", "file_name": "jdk.rpm", "package_format": "RPM", "operation": operation,
		}}
		err := Run(context.Background(), nil, task, &output)
		if err == nil || !strings.Contains(err.Error(), "RPM upgrade requires a durable task recovery checkpoint") {
			t.Fatalf("unsafe RPM request accepted: %v", err)
		}
	}
}
