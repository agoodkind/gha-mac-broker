package runnerpool

import (
	"context"
	"testing"
)

func TestEnqueueIfAbsentDeduplicatesQueuedAndActiveJobs(t *testing.T) {
	t.Parallel()

	pool := New(Options{RunnerCount: 1, JobsPerVM: 1}, nil, nil, nil, nil)
	job := Job{Repo: "agoodkind/lmd", JobID: 148985797756, RunID: 48476869148}

	added, err := pool.EnqueueIfAbsent(context.Background(), job)
	if err != nil {
		t.Fatalf("first EnqueueIfAbsent() error = %v", err)
	}

	if !added {
		t.Fatal("first EnqueueIfAbsent() = false, want true")
	}

	if !pool.HasJob(job.JobID) {
		t.Fatal("HasJob() = false after enqueue, want true")
	}

	addedAgain, err := pool.EnqueueIfAbsent(context.Background(), job)
	if err != nil {
		t.Fatalf("second EnqueueIfAbsent() error = %v", err)
	}

	if addedAgain {
		t.Fatal("second EnqueueIfAbsent() = true, want false for duplicate queued job")
	}

	pool.mu.Lock()
	pool.queue = nil
	pool.states[0].slots[0].busy = true
	pool.states[0].slots[0].jobID = job.JobID
	pool.mu.Unlock()

	if !pool.HasJob(job.JobID) {
		t.Fatal("HasJob() = false for busy slot, want true")
	}

	addedWhileBusy, err := pool.EnqueueIfAbsent(context.Background(), job)
	if err != nil {
		t.Fatalf("busy EnqueueIfAbsent() error = %v", err)
	}

	if addedWhileBusy {
		t.Fatal("busy EnqueueIfAbsent() = true, want false for active job")
	}
}
