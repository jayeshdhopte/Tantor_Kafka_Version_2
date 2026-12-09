package javaupgrade

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

type javaFileMetadata struct {
	Mode string `json:"mode"`
	UID  string `json:"uid"`
	GID  string `json:"gid"`
}

// The production caller supplies RunSudo. No shell interpolation of paths or
// file contents is used; base64 preserves whitespace through trimmed output.
func captureJavaFile(ctx context.Context, run javaRunner, path string) ([]byte, *javaFileMetadata, error) {
	if run == nil {
		run = localJavaFileCommand
	}
	stat := func() (string, error) {
		return run(ctx, "sh", "-c", `if [ -L "$1" ]; then exit 1; elif [ -e "$1" ]; then [ -f "$1" ] || exit 1; stat --printf='%f|%u|%g|%d|%i|%s|%y|%z' -- "$1"; else p=$(dirname -- "$1"); while [ ! -e "$p" ] && [ ! -L "$p" ]; do p=$(dirname -- "$p"); done; [ -d "$p" ] && [ -x "$p" ] || exit 1; printf MISSING; fi`, "tantor-file", path)
	}
	before, err := stat()
	if err != nil {
		return nil, nil, fmt.Errorf("inspect Java configuration %s: %w", path, err)
	}
	if before == "MISSING" {
		return nil, nil, nil
	}
	parts := strings.Split(before, "|")
	if len(parts) != 8 {
		return nil, nil, fmt.Errorf("invalid Java file metadata: %s", path)
	}
	mode, err := strconv.ParseUint(parts[0], 16, 32)
	if err != nil || mode&0170000 != 0100000 {
		return nil, nil, fmt.Errorf("Java configuration is not a regular file: %s", path)
	}
	size, sizeErr := strconv.ParseUint(parts[5], 10, 64)
	if sizeErr != nil || size > 1<<20 {
		return nil, nil, fmt.Errorf("Java configuration exceeds capture limit: %s", path)
	}
	for _, id := range parts[1:3] {
		if _, err := strconv.ParseUint(id, 10, 32); err != nil {
			return nil, nil, fmt.Errorf("invalid Java file owner: %s", path)
		}
	}
	encoded, err := run(ctx, "base64", "--wrap=0", "--", path)
	if err != nil {
		return nil, nil, fmt.Errorf("read Java configuration %s: %w", path, err)
	}
	data, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return nil, nil, fmt.Errorf("decode Java configuration %s: %w", path, err)
	}
	after, err := stat()
	if err != nil || after != before {
		return nil, nil, fmt.Errorf("Java configuration changed during capture: %s", path)
	}
	return data, &javaFileMetadata{fmt.Sprintf("%04o", mode&07777), parts[1], parts[2]}, nil
}

func localJavaFileCommand(ctx context.Context, cmd string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, cmd, args...).Output()
	return strings.TrimSpace(string(out)), err
}

func verifyCapturedJavaFile(ctx context.Context, run javaRunner, path string, data []byte, metadata *javaFileMetadata) error {
	actual, attrs, err := captureJavaFile(ctx, run, path)
	if err != nil {
		return err
	}
	if (attrs == nil) != (metadata == nil) || attrs != nil && *attrs != *metadata || !bytes.Equal(actual, data) {
		return fmt.Errorf("Java file content or permissions changed: %s", path)
	}
	return nil
}

func writeCapturedJavaFile(ctx context.Context, run javaRunner, path string, data []byte, metadata *javaFileMetadata) error {
	if metadata == nil {
		return writeRuntimeFile(ctx, run, path, data)
	}
	if err := writeJavaFileWithOwner(ctx, run, path, data, metadata.Mode, metadata.UID, metadata.GID); err != nil {
		return err
	}
	return verifyCapturedJavaFile(ctx, run, path, data, metadata)
}
