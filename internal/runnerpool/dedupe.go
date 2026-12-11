package runnerpool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// ErrPoolShuttingDown reports that a job could not be enqueued because the
// pool is already shutting down.
var ErrPoolShuttingDown = errors.New("runnerpool: enqueue after shutdown")

// EnqueueIfAbsent appends job to the FIFO queue when no queued or active slot
// already tracks job.JobID.
//
// When job.JobID is non-zero and already exists in the pending queue or on a
// busy worker slot, EnqueueIfAbsent returns (false, nil) without adding a
// duplicate entry. When the job is enqueued, it returns (true, nil).
//
// Example:
//
//	job := runnerpool.Job{Repo: "agoodkind/lmd", JobID: 148985797756, RunID: 48476869148}
//	first, err := pool.EnqueueIfAbsent(ctx, job)  // true, nil  (enqueued once)
//	second, err := pool.EnqueueIfAbsent(ctx, job) // false, nil (duplicate skipped)
//	if err != nil {
//		return err
//	}
//	// first == true, second == false
func (p *Pool) EnqueueIfAbsent(ctx context.Context, job Job) (bool, error) {
	if err := ctx.Err(); err != nil {
		slog.WarnContext(ctx, "runnerpool enqueue context failed", "err", err)

		return false, fmt.Errorf("runnerpool: enqueue: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.shuttingDown {
		slog.WarnContext(ctx, "runnerpool enqueue after shutdown")

		return false, ErrPoolShuttingDown
	}

	if job.JobID != 0 && p.hasJobLocked(job.JobID) {
		return false, nil
	}

	p.queue = append(p.queue, job)
	p.cond.Broadcast()

	return true, nil
}

// HasJob reports whether jobID is currently queued or running on any worker
// slot in the pool.
//
// A zero jobID always returns false.
//
// Example:
//
//	// While job 148985797756 is waiting in the FIFO queue or running on a VM slot:
//	// pool.HasJob(148985797756) == true
//	// Once the slot finishes the job:
//	// pool.HasJob(148985797756) == false
//	if !pool.HasJob(148985797756) {
//		slog.Info("job is not tracked by pool")
//	}
func (p *Pool) HasJob(jobID int64) bool {
	if jobID == 0 {
		return false
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	return p.hasJobLocked(jobID)
}

func (p *Pool) hasJobLocked(jobID int64) bool {
	for _, queued := range p.queue {
		if queued.JobID == jobID {
			return true
		}
	}

	for _, state := range p.states {
		for _, slot := range state.slots {
			if slot.busy && slot.jobID == jobID {
				return true
			}
		}
	}

	return false
}
