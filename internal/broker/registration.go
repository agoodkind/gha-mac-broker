package broker

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"goodkind.io/gha-mac-broker/internal/clock"
	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/ghapp"
)

// Validate both path components before using a capacity request with GitHub.
var repositoryName = regexp.MustCompile(`^[A-Za-z0-9-]+/[A-Za-z0-9_.-]+$`)

const registrationTimeout = 10 * time.Second

type runKey struct {
	repo string
	id   int64
}

type registrationPool struct {
	mu      sync.Mutex
	pending map[runKey]*registration
	workers sync.WaitGroup
	closed  bool
}

type registration struct {
	cfg     *config.Config
	result  chan *ghapp.JITConfig
	discard chan struct{}
	expires time.Time
	timer   *time.Timer
}

// PrepareRunner starts one repository registration without picking a VM.
//
// A retry extends the existing reservation until the new deadline.
// Runner names identify the run so idle VM checks ignore these registrations.
//
// Example:
//
//	runner registration prepared repo=owner/repo run_id=42
func (b *Binder) PrepareRunner(repo string, runID int64, expires time.Time) {
	owner, name, _ := strings.Cut(repo, "/")
	if !repositoryName.MatchString(repo) || name == "." || name == ".." || runID <= 0 {
		return
	}

	cfg := b.configSnapshot()
	key := runKey{repo: repo, id: runID}
	pool := &b.registrations
	pool.mu.Lock()
	defer pool.mu.Unlock()

	now := clock.System().Now()
	if pool.closed || !expires.After(now) {
		return
	}

	if entry := pool.pending[key]; entry != nil {
		if entry.cfg == cfg && entry.expires.After(now) {
			entry.expires = expires
			entry.timer.Reset(expires.Sub(now))

			return
		}

		pool.remove(key, entry)
	}

	if len(pool.pending) >= cfg.RunnerCount*normalizedJobsPerVM(cfg) {
		return
	}

	entry := &registration{
		cfg:     cfg,
		result:  make(chan *ghapp.JITConfig),
		discard: make(chan struct{}),
		expires: expires,
		timer:   nil,
	}
	pool.pending[key] = entry
	entry.timer = time.AfterFunc(
		expires.Sub(now),
		func() {
			pool.mu.Lock()
			defer pool.mu.Unlock()
			if pool.pending[key] == entry && !entry.expires.After(clock.System().Now()) {
				pool.remove(key, entry)
			}
		},
	)
	pool.workers.Go(func() {
		b.registerAhead(key, owner, name, entry)
	})
}

// remove discards a registration while the caller owns the pool lock.
func (p *registrationPool) remove(key runKey, entry *registration) {
	delete(p.pending, key)
	entry.timer.Stop()
	close(entry.discard)
}

func (b *Binder) registerAhead(key runKey, owner, name string, entry *registration) {
	defer close(entry.result)
	// Use the normal prefix for startup cleanup, but never impersonate an idle VM.
	runner := fmt.Sprintf("%s-run-%d-%s", entry.cfg.Tart.VMNamePrefix, key.id, rand.Text()[:10])
	logger := slog.With("repo", key.repo, "run_id", key.id, "runner", runner)
	start := clock.System().Now()
	ctx, cancel := context.WithTimeout(context.Background(), registrationTimeout)
	jit, err := b.generateJIT(ctx, owner, name, runner)
	cancel()
	if err != nil {
		logger.Warn("runner preparation failed", "err", err)

		return
	}

	logger.Info("runner registration prepared", "duration_us", time.Since(start).Microseconds())
	select {
	case entry.result <- jit:
		return
	case <-entry.discard:
		ctx, cancel := context.WithTimeout(context.Background(), registrationTimeout)
		defer cancel()
		if err := b.gh.DeleteRunner(ctx, key.repo, jit.Runner.ID); err != nil {
			logger.Warn("unused runner registration cleanup failed", "err", err)

			return
		}

		logger.Info("unused runner registration removed")
	}
}

// take transfers exclusive ownership to the first matching job.
func (p *registrationPool) take(key runKey, cfg *config.Config) *registration {
	p.mu.Lock()
	defer p.mu.Unlock()

	entry := p.pending[key]
	if entry == nil {
		return nil
	}

	if entry.cfg != cfg || !entry.expires.After(clock.System().Now()) {
		p.remove(key, entry)

		return nil
	}

	delete(p.pending, key)
	entry.timer.Stop()

	return entry
}

func (b *Binder) registrationForJob(
	ctx context.Context,
	owner string,
	name string,
	runner string,
	runID int64,
) (*ghapp.JITConfig, bool, error) {
	key := runKey{repo: owner + "/" + name, id: runID}
	if entry := b.registrations.take(key, b.configSnapshot()); entry != nil {
		select {
		case <-ctx.Done():
			close(entry.discard)
			slog.WarnContext(ctx, "runner registration wait canceled", "err", ctx.Err())

			return nil, false, fmt.Errorf("wait for runner registration: %w", ctx.Err())
		case jit := <-entry.result:
			if jit != nil {
				return jit, true, nil
			}
		}
	}

	jit, err := b.generateJIT(ctx, owner, name, runner)

	return jit, false, err
}

// CloseRegistrations releases unused GitHub runners during shutdown.
//
// The pool waits for background GitHub requests after its workers finish.
// Active jobs keep their registrations.
//
// Example:
//
//	unused runner registration removed
func (b *Binder) CloseRegistrations() {
	pool := &b.registrations
	pool.mu.Lock()

	pool.closed = true

	for key, entry := range pool.pending {
		pool.remove(key, entry)
	}

	pool.mu.Unlock()

	pool.workers.Wait()
}
