package cas

import (
	"context"
	"fmt"
	"log/slog"
	"os"
)

// All repository sockets share this limit. A blocked system call keeps one slot
// until the file system returns, even if the compiler has stopped waiting.
const maxArtifactReads = 16

type artifactReader struct {
	slots    chan struct{}
	readFile func(string) ([]byte, error)
}

func newArtifactReader() *artifactReader {
	return &artifactReader{slots: make(chan struct{}, maxArtifactReads), readFile: os.ReadFile}
}

func (r *artifactReader) read(parent context.Context, path string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, proxyRequestTimeout)
	defer cancel()

	select {
	case r.slots <- struct{}{}:
	case <-ctx.Done():
		slog.WarnContext(ctx, "cas file reader unavailable", "err", ctx.Err())

		return nil, fmt.Errorf("wait for a file reader: %w", ctx.Err())
	}

	type result struct {
		data []byte
		err  error
	}

	// The compiler can cancel while the operating system opens the file.
	// Only the caller can send the bytes to the remote cache.
	done := make(chan result, 1)
	go func() {
		defer func() {
			if failure := recover(); failure != nil {
				slog.Error("cas artifact read panicked", "error", failure)
				done <- result{data: nil, err: fmt.Errorf("%w: %v", errProxyPanic, failure)}
			}

			<-r.slots
		}()

		if ctx.Err() != nil {
			return
		}

		data, err := r.readFile(path)
		done <- result{data, err}
	}()

	var out result
	select {
	case <-ctx.Done():
	case out = <-done:
	}

	if err := ctx.Err(); err != nil {
		slog.WarnContext(ctx, "cas file read interrupted", "err", err)

		return nil, fmt.Errorf("read compiler output: %w", err)
	}

	return out.data, out.err
}
