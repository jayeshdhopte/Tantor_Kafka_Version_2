package javaupgrade

import (
	"context"
	"strings"
	"testing"
)

func TestProgressRetainsFinalOutput(t *testing.T) {
	var final strings.Builder
	var received []string
	ctx := WithProgress(context.Background(), func(s string) { received = append(received, s) })
	writer, finish := wrapProgress(ctx, &final)
	writer.Write([]byte("Package verified\n"))
	writer.Write([]byte("System and Kafka verified\n"))
	finish()
	if len(received) == 0 || received[len(received)-1] != final.String() {
		t.Fatalf("final progress lost: %v", received)
	}
}
