//go:build linux

package javaupgrade

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPreviewIsReadOnlyAndBindsExecutionToHostState(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(map[bool]string{false: "system", true: "shared"}[shared], func(t *testing.T) {
			base, task := crossFixture(t)
			oldRoot := runtimeUnitRoot
			runtimeUnitRoot = filepath.Join(filepath.Dir(base.originalHome), "overrides")
			t.Cleanup(func() { runtimeUnitRoot = oldRoot })
			f := &kafkaOnlyExecutor{crossExecutor: base}
			f.unrelated = shared
			task.Parameters["operation"] = "PREVIEW"
			var output strings.Builder
			if err := Run(context.Background(), f, task, &output); err != nil {
				t.Fatal(err, output.String())
			}
			prefix := "JAVA_UPGRADE_PREVIEW "
			var preview UpgradePreview
			for _, line := range strings.Split(output.String(), "\n") {
				if strings.HasPrefix(line, prefix) {
					if e := json.Unmarshal([]byte(strings.TrimPrefix(line, prefix)), &preview); e != nil {
						t.Fatal(e)
					}
				}
			}
			if len(preview.Fingerprint) != 64 || len(preview.PlannedChanges) == 0 || len(preview.ServiceImpact) != 2 || preview.Reason == "" {
				t.Fatalf("incomplete preview %+v", preview)
			}
			if shared && preview.Mode != KafkaOnlyMode {
				t.Fatal(preview.Mode)
			}
			if len(f.calls) != 0 || len(f.forbidden) != 0 || f.pending != "" || f.runtimeTarget != "" {
				t.Fatal("preview mutated Java/services")
			}
			if _, e := os.Stat(filepath.Join(base.work, "recovery.json")); !os.IsNotExist(e) {
				t.Fatal("preview staged upgrade state")
			}
			unitPath := filepath.Join(f.unitDir, "broker.service")
			unit, _ := os.ReadFile(unitPath)
			if e := os.WriteFile(unitPath, append(unit, []byte("# administrator edit\n")...), 0644); e != nil {
				t.Fatal(e)
			}
			task.Parameters["operation"] = ""
			task.Parameters["upgrade_mode"] = string(preview.Mode)
			task.Parameters["preview_fingerprint"] = preview.Fingerprint
			output.Reset()
			err := Run(context.Background(), f, task, &output)
			if err == nil || !strings.Contains(err.Error(), "preview is stale") || len(f.calls) != 0 {
				t.Fatalf("stale preview executed: %v %v", err, f.calls)
			}
		})
	}
}

func TestConfirmedPreviewExecutesOnlyApprovedMode(t *testing.T) {
	base, task := crossFixture(t)
	oldRoot := runtimeUnitRoot
	runtimeUnitRoot = filepath.Join(filepath.Dir(base.originalHome), "overrides")
	t.Cleanup(func() { runtimeUnitRoot = oldRoot })
	f := &kafkaOnlyExecutor{crossExecutor: base}
	f.unrelated = true
	task.Parameters["operation"] = "PREVIEW"
	var output strings.Builder
	if err := Run(context.Background(), f, task, &output); err != nil {
		t.Fatal(err)
	}
	var preview UpgradePreview
	for _, line := range strings.Split(output.String(), "\n") {
		if strings.HasPrefix(line, "JAVA_UPGRADE_PREVIEW ") {
			if e := json.Unmarshal([]byte(strings.TrimPrefix(line, "JAVA_UPGRADE_PREVIEW ")), &preview); e != nil {
				t.Fatal(e)
			}
		}
	}
	task.Parameters["operation"] = ""
	task.Parameters["upgrade_mode"] = string(preview.Mode)
	task.Parameters["preview_fingerprint"] = preview.Fingerprint
	output.Reset()
	if err := Run(context.Background(), f, task, &output); err != nil {
		t.Fatal(err, output.String())
	}
	if f.runtimeTarget == "" || f.current != filepath.Join(f.originalHome, "bin/java") || len(f.forbidden) > 0 {
		t.Fatal("confirmed Kafka-only plan changed system Java")
	}
}

func TestPreviewRejectsChangedPackageMetadata(t *testing.T) {
	base, task := crossFixture(t)
	f := &kafkaOnlyExecutor{crossExecutor: base}
	oldRoot := runtimeUnitRoot
	runtimeUnitRoot = filepath.Join(filepath.Dir(base.originalHome), "overrides")
	t.Cleanup(func() { runtimeUnitRoot = oldRoot })
	task.Parameters["operation"] = "PREVIEW"
	var output strings.Builder
	if err := Run(context.Background(), f, task, &output); err != nil {
		t.Fatal(err)
	}
	var preview UpgradePreview
	for _, line := range strings.Split(output.String(), "\n") {
		if strings.HasPrefix(line, "JAVA_UPGRADE_PREVIEW ") {
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "JAVA_UPGRADE_PREVIEW ")), &preview); err != nil {
				t.Fatal(err)
			}
		}
	}
	task.Parameters["operation"] = ""
	task.Parameters["upgrade_mode"] = string(preview.Mode)
	task.Parameters["preview_fingerprint"] = preview.Fingerprint
	task.Parameters["file_name"] = "different.tgz"
	output.Reset()
	err := Run(context.Background(), f, task, &output)
	if err == nil || !strings.Contains(err.Error(), "preview is stale") || len(f.calls) > 0 {
		t.Fatalf("changed artifact metadata executed: %v", err)
	}
}
