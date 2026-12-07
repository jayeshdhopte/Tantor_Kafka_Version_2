package javaupgrade

import (
	"context"
	"io"
	"strings"
)

type progressKey struct{}

// WithProgress supplies best-effort snapshots without blocking service changes
// on HTTP delivery. Final task results remain the authoritative durable result.
func WithProgress(ctx context.Context, report func(string)) context.Context {
	return context.WithValue(ctx, progressKey{}, report)
}

type progressWriter struct {
	destination io.Writer
	text        strings.Builder
	queue       chan string
}

func (w *progressWriter) Write(p []byte) (int, error) {
	n, err := w.destination.Write(p)
	if left := 131072 - w.text.Len(); left > 0 {
		take := n
		if take > left {
			take = left
		}
		w.text.Write(p[:take])
		snapshot := w.text.String()
		select {
		case w.queue <- snapshot:
		default:
			select {
			case <-w.queue:
			default:
			}
			select {
			case w.queue <- snapshot:
			default:
			}
		}
	}
	return n, err
}
func wrapProgress(ctx context.Context, destination io.Writer) (io.Writer, func()) {
	report, _ := ctx.Value(progressKey{}).(func(string))
	if report == nil {
		return destination, func() {}
	}
	queue := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for snapshot := range queue {
			report(snapshot)
		}
	}()
	return &progressWriter{destination: destination, queue: queue}, func() { close(queue); <-done }
}
