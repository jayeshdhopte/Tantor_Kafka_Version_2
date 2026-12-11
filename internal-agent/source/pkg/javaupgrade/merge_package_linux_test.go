//go:build linux

package javaupgrade

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

type mergedStageRecorder struct {
	crossExecutor
	stagedSource string
}

func (e *mergedStageRecorder) RunSudo(ctx context.Context, command string, args ...string) (string, string, error) {
	if command == "install" && len(args) > 1 && strings.HasPrefix(filepath.Base(args[len(args)-1]), "jdk.") {
		e.stagedSource = args[len(args)-2]
	}
	return e.crossExecutor.RunSudo(ctx, command, args...)
}
func TestMergedTGZMetadataReachesUpgradeEngine(t *testing.T) {
	base, task := crossFixture(t)
	f := &mergedStageRecorder{crossExecutor: base}
	task.Parameters["file_name"] = "target-jdk.tgz"
	task.Parameters["package_format"] = "TAR_GZ"
	var output strings.Builder
	if err := Run(context.Background(), f, task, &output); err != nil {
		t.Fatal(err, output.String())
	}
	expected := filepath.Join(task.Parameters["parcel_dir"], ".downloads", "java-"+task.Parameters["artifact_id"]+".tgz")
	if f.stagedSource != expected {
		t.Fatalf("wrong source: %s; expected %s", f.stagedSource, expected)
	}
}
