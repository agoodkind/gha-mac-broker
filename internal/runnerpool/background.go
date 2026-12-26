package runnerpool

import (
	"context"
	"log/slog"
)

// StartInBackground deletes stale runners, adopts running VMs, and starts the
// workers and the reconciler without blocking the caller.
//
// The caller can serve requests immediately. The pool queues jobs until its
// workers start, and Snapshot reports Starting until then. StartInBackground
// calls abort when startup panics, because the pool cannot run jobs after that.
//
// Example:
//
//	before adoption: {"healthy": false, "ready": false, "starting": true}
//	after adoption:  {"healthy": true, "ready": true, "starting": false}
func (p *Pool) StartInBackground(
	ctx context.Context,
	abort func(),
	cleaner StaleRunnerCleaner,
	runnerNamePrefix string,
) {
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				slog.ErrorContext(ctx, "runnerpool startup panic recovered", "err", recovered)
				abort()
			}
		}()
		// Delete first. A runner registered for a new job is also offline until
		// its VM connects.
		deleteStaleRunners(ctx, cleaner, runnerNamePrefix)
		p.Start(ctx)
		p.StartReconcile(ctx, 0, nil)
		slog.InfoContext(ctx, "runnerpool startup finished")
	}()
}
