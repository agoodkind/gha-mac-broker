package runnerpool

import (
	"context"
	"testing"
	"testing/synctest"
)

func TestCancelRunSkipsQueuedJobAndPreservesOrder(t *testing.T) {
	t.Parallel()

	synctest.Test(
		t,
		func(t *testing.T) {
			jobs := []Job{
				{Repo: "owner/first", JobID: 1, RunID: 10},
				{Repo: "owner/canceled", JobID: 2, RunID: 10},
				{Repo: "owner/unknown", JobID: 0, RunID: 11},
				{Repo: "owner/last", JobID: 3, RunID: 12},
			}
			runner := newFakeRunner(len(jobs))
			pool := New(Options{RunnerCount: 1}, newFakeWarmer(), runner, nil, nil)

			for _, job := range jobs {
				if err := pool.Enqueue(t.Context(), job); err != nil {
					t.Fatalf("Enqueue(%d): %v", job.JobID, err)
				}
			}

			pool.CancelRun(0)
			pool.CancelRun(99)
			pool.CancelRun(2)

			pool.Start(t.Context())
			defer pool.Shutdown(t.Context())
			synctest.Wait()

			calls := runner.Calls()
			want := []string{"owner/first", "owner/unknown", "owner/last"}
			if len(calls) != len(want) {
				t.Fatalf("runner calls = %v, want repos %v", calls, want)
			}

			for i, repo := range want {
				if calls[i].Repo != repo {
					t.Fatalf("call %d repo = %q, want %q", i, calls[i].Repo, repo)
				}
			}
		},
	)
}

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
