package javaupgrade

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
)

type UpgradeMode string

const (
	SystemLevelMode UpgradeMode = "SYSTEM_LEVEL"
	KafkaOnlyMode   UpgradeMode = "KAFKA_ONLY"
)

// ModeDecision describes a read-only host assessment. It is not authorization
// to change Java. The approved mode must be checked again before execution.
type ModeDecision struct {
	Mode   UpgradeMode `json:"mode"`
	Reason string      `json:"reason"`
}

// SelectUpgradeMode deliberately treats any unrelated live JVM as a shared
// host, including a bundled JDK: its next invocation may use system Java.
// An unreadable process is never evidence that a system upgrade is safe.
func SelectUpgradeMode(ctx context.Context, run javaRunner, processes string, selectedPIDs map[string]bool) (ModeDecision, error) {
	decision := ModeDecision{Mode: SystemLevelMode, Reason: "No unrelated running Java processes detected; system configuration and Kafka health still require validation"}
	pidPattern := regexp.MustCompile(`^[1-9][0-9]*$`)
	var shared []string
	for _, line := range strings.Split(processes, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 {
			return ModeDecision{}, fmt.Errorf("cannot assess Java upgrade mode: malformed process inventory")
		}
		if fields[1] != "java" {
			continue
		}
		if !pidPattern.MatchString(fields[0]) {
			return ModeDecision{}, fmt.Errorf("cannot assess Java upgrade mode: invalid Java PID")
		}
		if selectedPIDs[fields[0]] {
			continue
		}
		binary, err := run(ctx, "readlink", "-f", "--", "/proc/"+fields[0]+"/exe")
		binary = strings.TrimSpace(binary)
		if err != nil || !filepath.IsAbs(binary) || filepath.Clean(binary) != binary || filepath.Base(binary) != "java" || strings.ContainsAny(binary, "\r\n") {
			return ModeDecision{}, fmt.Errorf("cannot verify Java dependency for PID %s; no upgrade permitted", fields[0])
		}
		shared = append(shared, fmt.Sprintf("PID %s (%s)", fields[0], binary))
	}
	if len(shared) > 0 {
		decision.Mode = KafkaOnlyMode
		decision.Reason = "Shared host: unrelated Java processes " + strings.Join(shared, ", ") + "; preserve system Java, alternatives, login profile and other applications"
	}
	return decision, nil
}

func validateApprovedMode(decision ModeDecision, approved string) error {
	if approved == "" {
		return nil
	} // Legacy system-only requests remain supported.
	if approved != string(SystemLevelMode) && approved != string(KafkaOnlyMode) {
		return fmt.Errorf("unsupported approved Java upgrade mode %q", approved)
	}
	if approved != string(decision.Mode) {
		return fmt.Errorf("Java upgrade mode changed from approved %s to %s; refresh preview and obtain confirmation; no automatic mode change permitted", approved, decision.Mode)
	}
	return nil
}
