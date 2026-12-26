package queuesweep_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"goodkind.io/gha-mac-broker/internal/ghapp"
	"goodkind.io/gha-mac-broker/internal/queuesweep"
	"goodkind.io/gha-mac-broker/internal/runnerpool"
)

type fakeGitHub struct {
	mu        sync.Mutex
	jobs      []ghapp.QueuedPoolJob
	cancelled []int64
	// closedScans receives one value for each closed pull request scan.
	closedScans chan struct{}
}

func (f *fakeGitHub) CancelClosedPullRequestRuns(ctx context.Context) (int, error) {
	select {
	case f.closedScans <- struct{}{}:
	case <-ctx.Done():
	}

	return 0, nil
}

func (f *fakeGitHub) ListQueuedPoolJobs(
	_ context.Context,
	_ []string,
	_ []string,
) ([]ghapp.QueuedPoolJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]ghapp.QueuedPoolJob(nil), f.jobs...), nil
}

func (f *fakeGitHub) CancelRun(_ context.Context, _ string, runID int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelled = append(f.cancelled, runID)

	return nil
}

type fakePool struct {
	mu       sync.Mutex
	snap     runnerpool.Snapshot
	tracked  map[int64]bool
	enqueued []runnerpool.Job
}

func (p *fakePool) EnqueueIfAbsent(_ context.Context, job runnerpool.Job) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.tracked == nil {
		p.tracked = make(map[int64]bool)
	}

	if p.tracked[job.JobID] {
		return false, nil
	}

	p.tracked[job.JobID] = true
	p.enqueued = append(p.enqueued, job)

	return true, nil
}

func (p *fakePool) HasJob(jobID int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.tracked[jobID]
}

func (p *fakePool) Status(_ context.Context) (runnerpool.Snapshot, []runnerpool.WorkerView) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.snap, nil
}

func TestSweepOnceRecoversMissedWebhookJob(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	gh := &fakeGitHub{
		jobs: []ghapp.QueuedPoolJob{
			{
				Repo:      "agoodkind/lmd",
				RunID:     48476869148,
				JobID:     148985797756,
				Labels:    []string{"agk-local-macos-26"},
				CreatedAt: now.Add(-30 * time.Second),
			},
			{
				Repo:      "agoodkind/lmd",
				RunID:     48476869999,
				JobID:     148985799999,
				Labels:    []string{"agk-local-macos-26"},
				CreatedAt: now.Add(-2 * time.Second),
			},
		},
	}
	pool := &fakePool{
		snap: runnerpool.Snapshot{RunnerCount: 2, Idle: 2, Healthy: true, Ready: true},
	}

	res, err := queuesweep.SweepOnce(
		context.Background(),
		gh,
		pool,
		queuesweep.ConfigSnapshot{
			Repos:  []string{"agoodkind/lmd"},
			Labels: []string{"agk-local-macos-26"},
		},
		queuesweep.Options{Now: func() time.Time { return now }},
	)
	if err != nil {
		t.Fatalf("SweepOnce() error = %v", err)
	}

	if res.Recovered != 1 || res.Cancelled != 0 {
		t.Fatalf("result = %+v, want Recovered=1 Cancelled=0", res)
	}

	if len(pool.enqueued) != 1 || pool.enqueued[0].JobID != 148985797756 {
		t.Fatalf("enqueued = %+v, want job 148985797756", pool.enqueued)
	}
}

func TestSweepOnceCancelsStrandedUnhealthyJob(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 10, 8, 5, 0, 0, time.UTC)
	gh := &fakeGitHub{
		jobs: []ghapp.QueuedPoolJob{
			{
				Repo:      "agoodkind/iphone-cell-tunnel",
				RunID:     48483474776,
				JobID:     148936953476,
				Labels:    []string{"agk-local-macos-26"},
				CreatedAt: now.Add(-4 * time.Minute),
			},
		},
	}
	pool := &fakePool{
		snap: runnerpool.Snapshot{RunnerCount: 2, Idle: 0, Busy: 0, Healthy: false, Ready: false},
	}

	res, err := queuesweep.SweepOnce(
		context.Background(),
		gh,
		pool,
		queuesweep.ConfigSnapshot{
			Repos:  []string{"agoodkind/iphone-cell-tunnel"},
			Labels: []string{"agk-local-macos-26"},
		},
		queuesweep.Options{Now: func() time.Time { return now }},
	)
	if err != nil {
		t.Fatalf("SweepOnce() error = %v", err)
	}

	if res.Cancelled != 1 || len(gh.cancelled) != 1 || gh.cancelled[0] != 48483474776 {
		t.Fatalf("cancelled = %v (result %+v), want run 48483474776", gh.cancelled, res)
	}
}

func TestSweepOnceDoesNotCancelWhenPoolIsBusyAndHealthy(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 10, 8, 5, 0, 0, time.UTC)
	gh := &fakeGitHub{
		jobs: []ghapp.QueuedPoolJob{
			{
				Repo:      "agoodkind/lmd",
				RunID:     500,
				JobID:     5001,
				Labels:    []string{"agk-local-macos-26"},
				CreatedAt: now.Add(-5 * time.Minute),
			},
		},
	}
	pool := &fakePool{
		snap:    runnerpool.Snapshot{RunnerCount: 2, Idle: 0, Busy: 2, Healthy: true, Ready: false},
		tracked: map[int64]bool{5001: true},
	}

	res, err := queuesweep.SweepOnce(
		context.Background(),
		gh,
		pool,
		queuesweep.ConfigSnapshot{
			Repos:  []string{"agoodkind/lmd"},
			Labels: []string{"agk-local-macos-26"},
		},
		queuesweep.Options{Now: func() time.Time { return now }},
	)
	if err != nil {
		t.Fatalf("SweepOnce() error = %v", err)
	}

	if res.Cancelled != 0 || res.Recovered != 0 {
		t.Fatalf("result = %+v, want zero actions while pool is healthy and busy", res)
	}
}

func TestStartSweepsUntilCanceled(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	gh := &fakeGitHub{
		jobs: []ghapp.QueuedPoolJob{
			{
				Repo:      "agoodkind/lmd",
				RunID:     77,
				JobID:     7701,
				Labels:    []string{"agk-local-macos-26"},
				CreatedAt: now.Add(-30 * time.Second),
			},
		},
	}
	pool := &fakePool{
		snap: runnerpool.Snapshot{RunnerCount: 1, Idle: 1, Healthy: true, Ready: true},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := queuesweep.Start(
		ctx,
		gh,
		pool,
		func() queuesweep.ConfigSnapshot {
			return queuesweep.ConfigSnapshot{
				Repos:  []string{"agoodkind/lmd"},
				Labels: []string{"agk-local-macos-26"},
			}
		},
		queuesweep.Options{
			Interval: 15 * time.Millisecond,
			Now:      func() time.Time { return now },
		},
	)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pool.HasJob(7701) {
			cancel()
			<-done

			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("queuesweep.Start did not recover missed job before deadline")
}

func TestStartScansClosedPullRequestsOnFullSweep(t *testing.T) {
	t.Parallel()

	gh := &fakeGitHub{closedScans: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := queuesweep.Start(
		ctx,
		gh,
		&fakePool{},
		nil,
		queuesweep.Options{Interval: time.Hour, FullSweepInterval: time.Millisecond},
	)

	select {
	case <-gh.closedScans:
	case <-time.After(5 * time.Second):
		t.Fatal("full sweep did not scan closed pull requests")
	}

	cancel()
	<-done
}

func TestSweepOnceKeepsWaitingJobWhilePoolStarts(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	gh := &fakeGitHub{
		jobs: []ghapp.QueuedPoolJob{
			{Repo: "agoodkind/lmd", RunID: 9, JobID: 90, CreatedAt: now.Add(-10 * time.Minute)},
		},
	}
	pool := runnerpool.New(runnerpool.Options{RunnerCount: 1, JobsPerVM: 1}, nil, nil, nil, nil)

	res, err := queuesweep.SweepOnce(
		t.Context(),
		gh,
		pool,
		queuesweep.ConfigSnapshot{Labels: []string{"agk-local-macos-26"}},
		queuesweep.Options{Now: func() time.Time { return now }},
	)
	if err != nil {
		t.Fatalf("SweepOnce() error = %v", err)
	}

	if res.Cancelled != 0 || len(gh.cancelled) != 0 {
		t.Fatalf("result = %+v, cancelled runs = %v, want no cancellation", res, gh.cancelled)
	}
}

func TestStartRecoversJobMissedDuringRestart(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 26, 18, 51, 30, 0, time.UTC)
	gh := &fakeGitHub{
		jobs: []ghapp.QueuedPoolJob{
			{Repo: "agoodkind/lmd", RunID: 5, JobID: 50, CreatedAt: now.Add(-time.Minute)},
		},
	}
	pool := &fakePool{
		snap: runnerpool.Snapshot{RunnerCount: 1, Idle: 1, Healthy: true, Ready: true},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// A new process does not have recently routed repositories.
	done := queuesweep.Start(
		ctx,
		gh,
		pool,
		func() queuesweep.ConfigSnapshot {
			return queuesweep.ConfigSnapshot{Labels: []string{"agk-local-macos-26"}}
		},
		queuesweep.Options{
			Interval:          time.Millisecond,
			FullSweepInterval: time.Hour,
			Now:               func() time.Time { return now },
		},
	)

	deadline := time.After(5 * time.Second)

	for !pool.HasJob(50) {
		select {
		case <-deadline:
			t.Fatal("sweep did not recover the job after startup")
		case <-time.After(time.Millisecond):
		}
	}

	cancel()
	<-done
}
