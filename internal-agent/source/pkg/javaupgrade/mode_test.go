package javaupgrade

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestAutomaticUpgradeModeSelection(t *testing.T) {
	for _, tc := range []struct {
		name, processes, binary string
		allowed                 map[string]bool
		want                    UpgradeMode
		failRead, wantError     bool
	}{
		{name: "dedicated", processes: "10 java\n20 systemd", allowed: map[string]bool{"10": true}, want: SystemLevelMode},
		{name: "all Kafka stopped", processes: "20 systemd", want: SystemLevelMode},
		{name: "shared default Java", processes: "10 java\n30 java", binary: "/opt/jdk/bin/java", allowed: map[string]bool{"10": true}, want: KafkaOnlyMode},
		{name: "bundled Elasticsearch JDK", processes: "30 java", binary: "/usr/share/elasticsearch/jdk/bin/java", want: KafkaOnlyMode},
		{name: "unknown executable", processes: "30 java", failRead: true, wantError: true},
		{name: "deleted executable", processes: "30 java", binary: "/opt/jdk/bin/java (deleted)", wantError: true},
		{name: "relative executable", processes: "30 java", binary: "jdk/bin/java", wantError: true},
		{name: "invalid PID", processes: "bad java", wantError: true},
		{name: "malformed process inventory", processes: "30 java unknown", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			run := func(_ context.Context, command string, args ...string) (string, error) {
				calls++
				if command != "readlink" || strings.Join(args, " ") != "-f -- /proc/30/exe" {
					t.Fatalf("unexpected command: %s %v", command, args)
				}
				if tc.failRead {
					return "", errors.New("permission denied")
				}
				return tc.binary, nil
			}
			got, err := SelectUpgradeMode(context.Background(), run, tc.processes, tc.allowed)
			if (err != nil) != tc.wantError {
				t.Fatalf("decision=%+v error=%v", got, err)
			}
			if err == nil && (got.Mode != tc.want || got.Reason == "") {
				t.Fatalf("unexpected decision %+v", got)
			}
			if tc.want == SystemLevelMode && calls != 0 {
				t.Fatal("selected Kafka JVM must not be classified as unrelated")
			}
		})
	}
}

func TestApprovedModeCannotSilentlyChange(t *testing.T) {
	for _, mode := range []UpgradeMode{SystemLevelMode, KafkaOnlyMode} {
		decision := ModeDecision{Mode: mode}
		if err := validateApprovedMode(decision, string(mode)); err != nil {
			t.Fatal(err)
		}
		other := SystemLevelMode
		if mode == other {
			other = KafkaOnlyMode
		}
		if err := validateApprovedMode(decision, string(other)); err == nil {
			t.Fatal("approved mode changed silently")
		}
		if err := validateApprovedMode(decision, "AUTO"); err == nil {
			t.Fatal("unsupported approval accepted")
		}
	}
}
