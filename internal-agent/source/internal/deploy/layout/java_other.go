//go:build !linux

package layout

import (
	"context"

	"io.translab/tantor-agent/internal/executor"
)

type JavaRuntime struct {
	Home  string `json:"javaHome"`
	Major int    `json:"major"`
}

func ResolveJava(context.Context, executor.Executor, string, string, []int) (JavaRuntime, error) {
	return JavaRuntime{}, errPackagePlatform
}
