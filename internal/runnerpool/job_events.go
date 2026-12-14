package runnerpool

import (
	"context"
	"log/slog"
	"slices"
	"time"
)

const (
	pickupLimit      = 20 * time.Minute
	statusCompleted  = "completed"
	statusInProgress = "in_progress"
)

// JobStarted records that GitHub assigned the job to a runner.
//
// If another runner picked up a pending job, remove it from the queue.
// If this pool started it, stop its pickup timer.
//
// Example:
//
//	// Another runner picked up job 123 while it waited in the queue.
//	pool.JobStarted(123)
//	fmt.Println(pool.HasJob(123))
//	// Output: false
func (p *Pool) JobStarted(jobID int64) {
	if jobID == 0 {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.removeQueuedLocked(jobID, statusInProgress)

	for index := range p.states {
		state := &p.states[index]
		for slotIndex := range state.slots {
			slot := &state.slots[slotIndex]
			if slot.busy && slot.jobID == jobID && slot.pickup != nil {
				p.recordPickupLocked(state, slotIndex)

				return
			}
		}
	}
}

func (p *Pool) recordPickupLocked(state *workerState, slotIndex int) {
	slot := &state.slots[slotIndex]
	slot.stopPickup()
	slog.Info(
		"runnerpool job started",
		"repo",
		slot.repo,
		"run_id",
		slot.runID,
		"job_id",
		slot.jobID,
		"vm",
		state.vm.Name,
		"slot",
		slotIndex,
		"bind_age_seconds",
		bindAgeSeconds(slot.boundAt, p.options.Now()),
	)
}

// JobCompleted removes pending work when GitHub reports a terminal result.
//
// A running worker can finish writing its output.
//
// Example:
//
//	// Job 123 finished elsewhere before a slot opened.
//	pool.JobCompleted(123)
//	fmt.Println(pool.HasJob(123))
//	// Output: false
func (p *Pool) JobCompleted(jobID int64) {
	if jobID == 0 {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.removeQueuedLocked(jobID, statusCompleted)
}

func (p *Pool) removeQueuedLocked(jobID int64, status string) {
	p.queue = slices.DeleteFunc(
		p.queue,
		func(job Job) bool {
			if job.JobID != jobID {
				return false
			}

			slog.Info(
				"runnerpool removed queued job",
				"repo",
				job.Repo,
				"run_id",
				job.RunID,
				"job_id",
				jobID,
				"status",
				status,
			)

			return true
		},
	)
}

func (slot *slotState) stopPickup() {
	if slot.pickup != nil {
		slot.pickup.Stop()
		slot.pickup = nil
	}
}

func (p *Pool) watchPickupLocked(index, slotIndex int) {
	state := &p.states[index]
	slot := &state.slots[slotIndex]
	slog.Info(
		"runnerpool assigned slot",
		"repo",
		slot.repo,
		"job_id",
		slot.jobID,
		"run_id",
		slot.runID,
		"vm",
		state.vm.Name,
		"slot",
		slotIndex,
		"adopted",
		slot.adopted,
	)
	if slot.jobID == 0 {
		return
	}

	remaining := pickupLimit - p.options.Now().Sub(slot.boundAt)
	var timer *time.Timer
	timer = time.AfterFunc(
		remaining,
		func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.shuttingDown || slot.pickup != timer || !slot.busy || state.vm == nil ||
				slotIndex >= len(state.slots) || &state.slots[slotIndex] != slot {
				return
			}

			slog.Warn(
				"runnerpool job missed pickup deadline",
				"repo",
				slot.repo,
				"job_id",
				slot.jobID,
				"run_id",
				slot.runID,
				"vm",
				state.vm.Name,
				"slot",
				slotIndex,
				"bind_age_seconds",
				bindAgeSeconds(slot.boundAt, p.options.Now()),
			)
			p.cancelSlotLocked(state, slotIndex, errRecycle)
		},
	)
	slot.pickup = timer
}

func (p *Pool) cancelSlotLocked(state *workerState, slotIndex int, cause error) {
	slot := &state.slots[slotIndex]
	slog.Info(
		"runnerpool canceling job",
		"repo",
		slot.repo,
		"run_id",
		slot.runID,
		"job_id",
		slot.jobID,
		"vm",
		state.vm.Name,
		"slot",
		slotIndex,
		"reason",
		cause,
	)
	slot.stopPickup()
	state.recycle = true
	if slot.jobCancel != nil {
		slot.jobCancel(cause)
		slot.jobCancel = nil
	} else if slot.adopted {
		*slot = emptySlotState()
	}

	p.cond.Broadcast()
}

func (p *Pool) checkQueuedJobs(ctx context.Context) {
	if p.github == nil {
		return
	}

	p.mu.Lock()
	queue := slices.Clone(p.queue)
	p.mu.Unlock()

	for _, job := range queue {
		if job.JobID == 0 || job.Repo == "" {
			continue
		}

		status, err := p.github.WorkflowJobStatus(ctx, job.Repo, job.JobID)
		if err != nil {
			slog.WarnContext(
				ctx,
				"runnerpool kept queued job after lookup failed",
				"repo",
				job.Repo,
				"run_id",
				job.RunID,
				"job_id",
				job.JobID,
				"err",
				err,
			)

			continue
		}

		if status == statusCompleted || status == statusInProgress {
			p.mu.Lock()
			p.removeQueuedLocked(job.JobID, status)
			p.mu.Unlock()
		}
	}
}
