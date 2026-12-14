package runnerpool

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestJobEventsRemoveOnlyMatchingQueuedJobs(t *testing.T) {
	t.Parallel()

	pool := New(Options{RunnerCount: 1}, nil, nil, nil, nil)

	for _, id := range []int64{101, 102, 103} {
		job := Job{Repo: "owner/repo", JobID: id, RunID: 10}
		if err := pool.Enqueue(t.Context(), job); err != nil {
			t.Fatalf("Enqueue(%d): %v", id, err)
		}
	}

	pool.JobStarted(101)
	if pool.HasJob(101) || pool.Snapshot().Queued != 2 {
		t.Fatal("JobStarted should remove only job 101 from the queue")
	}

	pool.JobCompleted(102)
	if !pool.HasJob(103) || pool.Snapshot().Queued != 1 {
		t.Fatal("JobCompleted should leave only job 103 in the queue")
	}
}

type workflowJobGitHub struct {
	*fakeGitHub
	job    Job
	status string
}

func (g *workflowJobGitHub) WorkflowJobStatus(
	_ context.Context,
	repo string,
	jobID int64,
) (string, error) {
	if repo != g.job.Repo || jobID != g.job.JobID {
		return "", fmt.Errorf("unexpected workflow job lookup for %s#%d", repo, jobID)
	}

	return g.status, nil
}

func TestReconcileQueuedJobs(t *testing.T) {
	t.Parallel()

	job := Job{Repo: "owner/repo", RunID: 10, JobID: 101}
	github := &workflowJobGitHub{fakeGitHub: newFakeGitHub(), job: job, status: "queued"}
	pool := New(Options{RunnerCount: 1}, newFakeWarmer(), newFakeRunner(1), github, nil)

	if err := pool.Enqueue(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	if err := pool.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}

	if !pool.HasJob(job.JobID) {
		t.Fatal("reconciliation dropped a queued GitHub job")
	}

	github.status = "completed"
	if err := pool.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}

	if pool.HasJob(job.JobID) {
		t.Fatal("reconciliation kept a completed GitHub job in the queue")
	}
}

func TestWorkflowJobPickup(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name     string
		status   string
		started  bool
		wantBusy bool
	}{
		{name: "missed completion", status: "completed"},
		{name: "unclaimed listener", status: "queued"},
		{name: "missed start", status: "in_progress", wantBusy: true},
		{name: "start event", status: "queued", started: true, wantBusy: true},
	} {
		run := func(t *testing.T) {
			ctx := t.Context()
			job := Job{Repo: "owner/repo", JobID: 101, RunID: 10}
			github := &workflowJobGitHub{fakeGitHub: newFakeGitHub(), job: job, status: "queued"}
			runner := newBlockingRunner(1)
			prober := newFakeSlotProber()
			options := Options{RunnerCount: 1, PickupTimeout: 5 * time.Minute}
			pool := New(options, newFakeWarmer(), runner, github, prober)
			pool.Start(ctx)
			defer pool.Shutdown(ctx)

			if err := pool.Enqueue(ctx, job); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}

			call := waitStarted(t, runner)
			prober.SetRunning(call.VMName, call.SlotIndex, true)
			synctest.Wait()
			github.status = test.status
			if test.started {
				pool.JobStarted(job.JobID)
			}

			<-time.After(options.PickupTimeout)
			if err := pool.Reconcile(ctx); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			synctest.Wait()
			if test.status == "completed" {
				if pool.HasJob(job.JobID) || runner.Active() != 0 {
					t.Fatal("Reconcile kept a completed job on an active guest")
				}

				return
			}

			<-time.After(20*time.Minute - options.PickupTimeout - time.Nanosecond)
			synctest.Wait()
			if runner.Active() != 1 {
				t.Fatal("listener stopped before 20 minutes")
			}

			<-time.After(time.Nanosecond)
			synctest.Wait()
			if got := runner.Active() == 1; got != test.wantBusy {
				t.Fatalf("runner active at 20 minutes = %v, want %v", got, test.wantBusy)
			}
		}

		t.Run(
			test.name,
			func(t *testing.T) {
				synctest.Test(t, run)
			},
		)
	}
}
