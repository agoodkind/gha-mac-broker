// Package queuesweep periodically scans GitHub Actions for queued pool jobs
// to recover missed webhook deliveries and cancel runs stranded on an
// unavailable pool. It also cancels runs that a closed pull request left
// active.
package queuesweep

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"goodkind.io/gha-mac-broker/internal/clock"
	"goodkind.io/gha-mac-broker/internal/ghapp"
	"goodkind.io/gha-mac-broker/internal/runnerpool"
)

const (
	// DefaultInterval is how often the sweeper polls recently routed
	// repositories for queued pool jobs.
	DefaultInterval = 15 * time.Second

	// DefaultFullSweepInterval is how often the sweeper scans all installed
	// repositories when no recent /capacity hint exists.
	DefaultFullSweepInterval = 5 * time.Minute

	// DefaultClaimGrace delays recovery slightly so normal webhooks run first.
	DefaultClaimGrace = 10 * time.Second

	// DefaultStrandedTimeout is how long a queued pool job waits without an
	// active pool runner before the sweeper cancels its workflow run.
	DefaultStrandedTimeout = 180 * time.Second
)

// GitHubClient lists queued pool jobs and cancels stranded workflow runs.
type GitHubClient interface {
	ListQueuedPoolJobs(
		ctx context.Context,
		repos []string,
		poolLabels []string,
	) ([]ghapp.QueuedPoolJob, error)
	CancelRun(ctx context.Context, repo string, runID int64) error
	CancelClosedPullRequestRuns(ctx context.Context) (int, error)
}

// Pool exposes the runner pool operations needed by the sweeper.
type Pool interface {
	EnqueueIfAbsent(ctx context.Context, job runnerpool.Job) (bool, error)
	HasJob(jobID int64) bool
	Status(ctx context.Context) (runnerpool.Snapshot, []runnerpool.WorkerView)
}

// ConfigSnapshot supplies the live repository allowlist and pool labels.
type ConfigSnapshot struct {
	Repos  []string
	Labels []string
}

// Options configures SweepOnce and Start timing behavior.
type Options struct {
	Interval          time.Duration
	FullSweepInterval time.Duration
	ClaimGrace        time.Duration
	StrandedTimeout   time.Duration
	Now               func() time.Time
}

// Result summarizes actions taken during one sweep pass.
type Result struct {
	Recovered int
	Cancelled int
}

type panicError struct {
	message string
}

func (e *panicError) Error() string { return e.message }

// SweepOnce inspects queued pool jobs and either enqueues missed jobs or
// cancels runs stranded without an available pool.
//
// SweepOnce queries GitHub for queued jobs matching cfg.Labels across
// cfg.Repos. When a job has waited at least ClaimGrace, is not yet tracked by
// pool, and the pool is healthy, SweepOnce enqueues it to recover a missed
// webhook delivery. When a job has waited at least StrandedTimeout and either
// the pool is unhealthy or no worker is busy serving work, SweepOnce cancels
// the workflow run so CI does not hang indefinitely.
//
// Example:
//
//	// Suppose job 1002 has been queued 30s on a healthy pool after a dropped webhook,
//	// and job 2004 has been queued 4m while all VMs are down:
//	res, err := queuesweep.SweepOnce(ctx, gh, pool, cfg, queuesweep.Options{})
//	if err != nil {
//		return err
//	}
//	// res == queuesweep.Result{Recovered: 1, Cancelled: 1}
func SweepOnce(
	ctx context.Context,
	client GitHubClient,
	pool Pool,
	cfg ConfigSnapshot,
	opts Options,
) (Result, error) {
	opts = normalizeOptions(opts)
	var result Result

	if len(cfg.Labels) == 0 {
		return result, nil
	}

	jobs, err := client.ListQueuedPoolJobs(ctx, cfg.Repos, cfg.Labels)
	if err != nil {
		slog.WarnContext(ctx, "queuesweep list queued jobs failed", "err", err)

		return result, fmt.Errorf("queuesweep: list queued jobs: %w", err)
	}

	if len(jobs) == 0 {
		return result, nil
	}

	snap, _ := pool.Status(ctx)
	if snap.Starting {
		// A starting pool is not healthy yet. Cancelling here would stop jobs
		// that can run after the pool adopts its VMs.
		return result, nil
	}

	now := opts.Now()
	cancelledRuns := make(map[int64]struct{})

	for _, job := range jobs {
		recovered, cancelled := processQueuedJob(
			ctx,
			client,
			pool,
			job,
			now,
			snap,
			opts,
			cancelledRuns,
		)
		if recovered {
			result.Recovered++
		}

		if cancelled {
			result.Cancelled++
		}
	}

	if result.Recovered > 0 || result.Cancelled > 0 {
		slog.InfoContext(
			ctx,
			"queuesweep pass applied actions",
			"recovered",
			result.Recovered,
			"cancelled",
			result.Cancelled,
			"queued_jobs",
			len(jobs),
		)
	}

	return result, nil
}

func processQueuedJob(
	ctx context.Context,
	client GitHubClient,
	pool Pool,
	job ghapp.QueuedPoolJob,
	now time.Time,
	snap runnerpool.Snapshot,
	opts Options,
	cancelledRuns map[int64]struct{},
) (bool, bool) {
	age := now.Sub(job.CreatedAt)
	if job.CreatedAt.IsZero() {
		age = opts.ClaimGrace
	}

	if shouldCancelStranded(age, snap, opts.StrandedTimeout) {
		return false, cancelStrandedJob(ctx, client, job, age, snap, cancelledRuns)
	}

	if pool.HasJob(job.JobID) || age < opts.ClaimGrace || !snap.Healthy {
		return false, false
	}

	added, enqueueErr := pool.EnqueueIfAbsent(
		ctx,
		runnerpool.Job{
			Repo:  job.Repo,
			JobID: job.JobID,
			RunID: job.RunID,
		},
	)
	if enqueueErr != nil {
		slog.WarnContext(
			ctx,
			"queuesweep recover enqueue failed",
			"err",
			enqueueErr,
			"repo",
			job.Repo,
			"run_id",
			job.RunID,
			"job_id",
			job.JobID,
		)

		return false, false
	}

	if added {
		slog.InfoContext(
			ctx,
			"queuesweep recovered job",
			"repo",
			job.Repo,
			"run_id",
			job.RunID,
			"job_id",
			job.JobID,
			"queued_age",
			age,
		)
	}

	return added, false
}

func cancelStrandedJob(
	ctx context.Context,
	client GitHubClient,
	job ghapp.QueuedPoolJob,
	age time.Duration,
	snap runnerpool.Snapshot,
	cancelledRuns map[int64]struct{},
) bool {
	if _, done := cancelledRuns[job.RunID]; done {
		return false
	}

	if cancelErr := client.CancelRun(ctx, job.Repo, job.RunID); cancelErr != nil {
		slog.WarnContext(
			ctx,
			"queuesweep cancel stranded run failed",
			"err",
			cancelErr,
			"repo",
			job.Repo,
			"run_id",
			job.RunID,
			"job_id",
			job.JobID,
		)

		return false
	}

	cancelledRuns[job.RunID] = struct{}{}
	slog.WarnContext(
		ctx,
		"queuesweep cancelled stranded pool run",
		"repo",
		job.Repo,
		"run_id",
		job.RunID,
		"job_id",
		job.JobID,
		"queued_seconds",
		int(age.Seconds()),
		"pool_healthy",
		snap.Healthy,
		"pool_busy",
		snap.Busy,
	)

	return true
}

// Start runs SweepOnce on a periodic ticker until ctx is canceled and returns
// a channel closed when the goroutine exits.
//
// Fast ticks (Interval) poll only the repositories returned by configFunc so
// idle periods make no GitHub API calls while recently routed repositories
// recover dropped webhooks within seconds. Every FullSweepInterval, Start runs
// a full pass with an empty repository list so jobs queued without a prior
// /capacity probe are also covered. After the full pass, Start cancels runs
// that remain active for a closed pull request when its webhook never arrived.
//
// Example:
//
//	// Fast ticks scan recently routed repos every 15s; full sweeps cover all
//	// installed repos every 5m. Canceling ctx exits cleanly and closes done.
//	ctx, cancel := context.WithCancel(context.Background())
//	done := queuesweep.Start(ctx, gh, pool, cfgFunc, queuesweep.Options{Interval: 15 * time.Second})
//	cancel()
//	<-done
func Start(
	ctx context.Context,
	client GitHubClient,
	pool Pool,
	configFunc func() ConfigSnapshot,
	opts Options,
) <-chan struct{} {
	opts = normalizeOptions(opts)
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer func() {
			if rec := recover(); rec != nil {
				slog.ErrorContext(
					ctx,
					"queuesweep panic recovered",
					"err",
					&panicError{message: fmt.Sprintf("panic: %v", rec)},
				)
			}
		}()

		fastTicker := time.NewTicker(opts.Interval)
		defer fastTicker.Stop()

		fullTicker := time.NewTicker(opts.FullSweepInterval)
		defer fullTicker.Stop()

		// A restart can miss a webhook, and a new process does not know which
		// repositories were active. Scan all of them once after the pool starts.
		sweptAfterStartup := false

		for {
			select {
			case <-ctx.Done():
				return
			case <-fastTicker.C:
				var cfg ConfigSnapshot
				if configFunc != nil {
					cfg = configFunc()
				}

				if !sweptAfterStartup {
					if snapshot, _ := pool.Status(ctx); snapshot.Starting {
						continue
					}

					sweptAfterStartup = true
					cfg.Repos = nil
				} else if len(cfg.Repos) == 0 {
					continue
				}

				_, _ = SweepOnce(ctx, client, pool, cfg, opts)
			case <-fullTicker.C:
				var cfg ConfigSnapshot
				if configFunc != nil {
					cfg = configFunc()
				}

				cfg.Repos = nil
				_, _ = SweepOnce(ctx, client, pool, cfg, opts)

				if _, err := client.CancelClosedPullRequestRuns(ctx); err != nil {
					slog.WarnContext(ctx, "queuesweep closed pull request scan failed", "err", err)
				}
			}
		}
	}()

	return done
}

func normalizeOptions(opts Options) Options {
	if opts.Interval <= 0 {
		opts.Interval = DefaultInterval
	}

	if opts.FullSweepInterval <= 0 {
		opts.FullSweepInterval = DefaultFullSweepInterval
	}

	if opts.ClaimGrace <= 0 {
		opts.ClaimGrace = DefaultClaimGrace
	}

	if opts.StrandedTimeout <= 0 {
		opts.StrandedTimeout = DefaultStrandedTimeout
	}

	if opts.Now == nil {
		opts.Now = clock.System().Now
	}

	return opts
}

func shouldCancelStranded(
	age time.Duration,
	snap runnerpool.Snapshot,
	strandedTimeout time.Duration,
) bool {
	if age < strandedTimeout {
		return false
	}

	return !snap.Healthy || snap.Busy == 0
}
