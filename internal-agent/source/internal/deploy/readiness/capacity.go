package readiness

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"io.translab/tantor-agent/internal/deploy/layout"
	"io.translab/tantor-agent/internal/executor"
)

const diskSampleMiB = 16

// A small synchronous write on each distinct data filesystem is an admission
// sample, not a prediction of steady-state replication throughput.
func diskWriteSample(ctx context.Context, paths []string, exec executor.Executor) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	seen := map[string]bool{}
	var slowest float64
	data := make([]byte, 1024*1024)
	if _, err := rand.Read(data); err != nil {
		return 0, err
	}
	for _, path := range paths {
		if err := layout.CheckDirectory(path); err != nil {
			return 0, err
		}
		parent := path
		for {
			_, err := os.Stat(parent)
			if err == nil {
				break
			}
			if !os.IsNotExist(err) || parent == filepath.Dir(parent) {
				return 0, fmt.Errorf("no writable observation path for %s", path)
			}
			parent = filepath.Dir(parent)
		}
		out, _, err := exec.Run(ctx, "findmnt", "-n", "-o", "MAJ:MIN", "-T", parent)
		device := strings.TrimSpace(out)
		if err != nil || device == "" {
			return 0, fmt.Errorf("filesystem identity unavailable for %s", path)
		}
		if seen[device] {
			continue
		}
		seen[device] = true
		rate, err := sampleDevice(ctx, parent, data)
		if err != nil {
			return 0, err
		}
		if slowest == 0 || rate < slowest {
			slowest = rate
		}
	}
	if slowest <= 0 {
		return 0, fmt.Errorf("no data filesystem sample")
	}
	return slowest, nil
}

func sampleDevice(ctx context.Context, parent string, data []byte) (rate float64, err error) {
	file, err := os.CreateTemp(parent, ".tantor-readiness-*")
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = file.Close()
		if removeErr := os.Remove(file.Name()); err == nil && removeErr != nil {
			err = removeErr
		}
	}()
	started := time.Now()
	for i := 0; i < diskSampleMiB; i++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if _, err := file.Write(data); err != nil {
			return 0, err
		}
	}
	if err := file.Sync(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return diskSampleMiB / time.Since(started).Seconds(), nil
}
