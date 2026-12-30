// Package server wires the runner pool into HTTP handlers for the webhook,
// capacity, and health endpoints.
package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"goodkind.io/gha-mac-broker/internal/cas"
	"goodkind.io/gha-mac-broker/internal/clock"
	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/hostedload"
	"goodkind.io/gha-mac-broker/internal/hoststats"
	"goodkind.io/gha-mac-broker/internal/queuesweep"
	"goodkind.io/gha-mac-broker/internal/runnerpool"
	"goodkind.io/gha-mac-broker/internal/webhookcidrs"
)

const maxBodyBytes = 1 << 20

// pullRequestCancelTimeout bounds the background cancellation of a closed pull
// request's runs. The webhook handler acks immediately and does this work on a
// detached context, so GitHub closing the delivery connection at its ~10s
// deadline cannot abort the token lookup, listing, and per-run cancels midway.
const pullRequestCancelTimeout = 60 * time.Second

// pooler is the subset of runnerpool.Pool used by the server.
type pooler interface {
	Enqueue(ctx context.Context, job runnerpool.Job) error
	Ready() bool
	Snapshot() runnerpool.Snapshot
	Status(ctx context.Context) (runnerpool.Snapshot, []runnerpool.WorkerView)
	JobStarted(jobID int64)
	JobCompleted(jobID int64)
	CancelRun(jobID int64)
}

// statsProvider is the subset of hoststats.Sampler used by the server.
type statsProvider interface {
	Latest() hoststats.Sample
}

// runCanceller cancels the GitHub workflow runs a closed pull request leaves in
// flight. *ghapp.Client satisfies it. It is nil when no GitHub client is wired,
// in which case a pull_request close is acknowledged and no cancellation runs.
type runCanceller interface {
	CancelActiveRunsForHeadSHA(ctx context.Context, repo, headSHA string) (int, error)
}

type webhookAction string

const (
	webhookActionQueued     webhookAction = "queued"
	webhookActionInProgress webhookAction = "in_progress"
	webhookActionCompleted  webhookAction = "completed"
	// webhookActionClosed is the pull_request action for both a merge and a plain
	// close. GitHub never cancels a pull request's in-flight runs on either, so the
	// broker cancels them itself (see handlePullRequestClose).
	webhookActionClosed webhookAction = "closed"
)

// githubEventHeader names the webhook event, so the handler can tell a
// pull_request delivery from a workflow_job delivery even though both carry an
// action field. A workflow_job delivery leaves this unmatched and keeps the
// existing action switch.
// The canonical MIME form is "X-Github-Event"; net/http canonicalizes header keys
// on parse and lookup, so this matches GitHub's "X-GitHub-Event" delivery header.
const githubEventHeader = "X-Github-Event"

const eventPullRequest = "pull_request"

type webhookPayload struct {
	Action      webhookAction   `json:"action"`
	Repository  webhookRepo     `json:"repository"`
	WorkflowJob webhookJobField `json:"workflow_job"`
	PullRequest webhookPRField  `json:"pull_request"`
}

type webhookRepo struct {
	FullName string `json:"full_name"`
}

type webhookJobField struct {
	ID         int64    `json:"id"`
	Labels     []string `json:"labels"`
	RunID      int64    `json:"run_id"`
	Status     string   `json:"status"`
	Conclusion string   `json:"conclusion"`
	RunnerName string   `json:"runner_name"`
	RunnerID   int64    `json:"runner_id"`
}

// webhookPRField is the subset of a pull_request payload the broker reads to find
// the run a closed pull request left in flight.
type webhookPRField struct {
	Number int `json:"number"`
	Head   struct {
		SHA string `json:"sha"`
	} `json:"head"`
}

type capacityResponse struct {
	Available  bool `json:"available"`
	HostedFree bool `json:"hosted_free"`
	Healthy    bool `json:"healthy"`
	Warming    int  `json:"warming"`
}

type statusResponse struct {
	Snapshot  runnerpool.Snapshot     `json:"snapshot"`
	Workers   []runnerpool.WorkerView `json:"workers"`
	HostStats hoststats.Sample        `json:"host_stats"`
}

const casHTTPTimeout = 60 * time.Second

// Keep checking for follow-up jobs after a pool job outlasts its initial
// capacity check.
const recentRoutedRepoTTL = 10 * time.Minute

// Server handles the /webhook, /capacity, /status, and /healthz endpoints.
type Server struct {
	mux           *http.ServeMux
	mu            sync.RWMutex
	webhookKey    []byte
	capacityToken []byte
	webhookCIDRs  []*net.IPNet
	cfg           *config.Config
	pool          pooler
	hostedTracker *hostedload.Tracker
	stats         statsProvider
	runs          runCanceller
	casTokens     map[string][]byte
	casStore      *cas.Store
	casHandler    http.Handler
	casInitErr    error
	recentRepos   map[string]time.Time
	reservations  map[slotReservationKey]time.Time
	now           clock.Clock
}

// Option configures a Server built by New.
type Option func(*Server)

// WithRunCanceller wires the GitHub run canceller used to cancel a pull request's
// in-flight runs when it merges or closes. Without it, a pull_request close is
// acknowledged and no run is cancelled.
func WithRunCanceller(rc runCanceller) Option {
	return func(s *Server) { s.runs = rc }
}

// WithCAS mounts a custom compilation cache HTTP handler on the broker mux.
//
// The handler serves every prefix returned by cas.ServicePrefixes behind
// Bearer authentication and overrides automatic cas.Store creation from cfg.
//
// Example:
//
//	srv := server.New(
//		secret, cfg, token, cidrs, pool, tracker, stats,
//		server.WithCAS(casHandler),
//	)
//	srv.ServeHTTP(recorder, req)
func WithCAS(handler http.Handler) Option {
	return func(s *Server) { s.casHandler = handler }
}

type serverConfig struct {
	webhookKey    []byte
	capacityToken []byte
	webhookCIDRs  []*net.IPNet
	cfg           *config.Config
}

// New builds a Server and registers its routes on an internal mux.
func New(
	webhookKey []byte,
	cfg *config.Config,
	capacityToken []byte,
	webhookCIDRs []*net.IPNet,
	p pooler,
	hostedTracker *hostedload.Tracker,
	stats statsProvider,
	opts ...Option,
) *Server {
	s := &Server{
		mux:           http.NewServeMux(),
		mu:            sync.RWMutex{},
		webhookKey:    webhookKey,
		capacityToken: capacityToken,
		webhookCIDRs:  webhookCIDRs,
		cfg:           cfg,
		pool:          p,
		hostedTracker: hostedTracker,
		stats:         stats,
		runs:          nil,
		casTokens:     nil,
		casStore:      nil,
		casHandler:    nil,
		casInitErr:    nil,
		recentRepos:   make(map[string]time.Time),
		reservations:  make(map[slotReservationKey]time.Time),
		now:           clock.System(),
	}

	for _, opt := range opts {
		opt(s)
	}

	s.initCASFromConfig()

	s.mux.HandleFunc("/webhook", s.handleWebhook)
	s.mux.HandleFunc("/capacity", s.handleCapacity)
	s.mux.HandleFunc("/status", s.handleStatus)
	s.mux.HandleFunc("/healthz", s.handleHealthz)
	if s.casHandler != nil {
		authenticatedCAS := s.cacheAccess()

		for _, prefix := range cas.ServicePrefixes() {
			s.mux.Handle(prefix, authenticatedCAS)
		}
	}

	if len(webhookCIDRs) == 0 {
		slog.Warn("webhook IP guard disabled: no CIDRs configured")
	}

	return s
}

// Reconfigure swaps the config dependent request state used by live handlers.
func (s *Server) Reconfigure(
	webhookKey []byte,
	cfg *config.Config,
	capacityToken []byte,
	webhookCIDRs []*net.IPNet,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.webhookKey = append([]byte(nil), webhookKey...)
	s.capacityToken = append([]byte(nil), capacityToken...)
	if len(webhookCIDRs) > 0 {
		s.webhookCIDRs = append([]*net.IPNet(nil), webhookCIDRs...)
	}

	s.cfg = cfg
	if len(s.webhookCIDRs) == 0 {
		slog.Warn("webhook IP guard disabled: no CIDRs configured")
	}
}

// SetWebhookCIDRs atomically replaces the live /webhook IP allowlist without
// touching any other config fields.
func (s *Server) SetWebhookCIDRs(webhookCIDRs []*net.IPNet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.webhookCIDRs = append([]*net.IPNet(nil), webhookCIDRs...)
	if len(webhookCIDRs) == 0 {
		slog.Warn("webhook IP guard disabled: no CIDRs configured")
	}
}

// WebhookCIDRs returns a copy of the currently active /webhook IP allowlist.
func (s *Server) WebhookCIDRs() []*net.IPNet {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return append([]*net.IPNet(nil), s.webhookCIDRs...)
}

// WebhookCIDRsPath returns the configured cache path from the active config.
func (s *Server) WebhookCIDRsPath() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cfg == nil {
		return ""
	}

	return s.cfg.App.WebhookCIDRsPath
}

// RequireBearer wraps next with the broker's constant-time Bearer token check.
//
// Requests missing a matching Authorization Bearer token receive HTTP 401 and
// do not invoke next. Token updates applied via Reconfigure take effect
// immediately.
//
// Example:
//
//	protected := srv.RequireBearer(casHandler)
//	protected.ServeHTTP(recorder, req)
func (s *Server) RequireBearer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.checkBearerToken(w, r) {
			return
		}

		next.ServeHTTP(w, r)
	})
}

// ServeHTTP implements [http.Handler] by delegating to the internal mux.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(r.Context(), "http request", "method", r.Method, "path", r.URL.Path)
	s.mux.ServeHTTP(w, r)
}

func (s *Server) configSnapshot() serverConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return serverConfig{
		webhookKey:    s.webhookKey,
		capacityToken: s.capacityToken,
		webhookCIDRs:  s.webhookCIDRs,
		cfg:           s.cfg,
	}
}

func (s *Server) startWebhookCIDRsRefresh(ctx context.Context) {
	if err := webhookcidrs.RefreshOnce(
		ctx,
		s,
		s.WebhookCIDRsPath(),
		nil,
		webhookcidrs.DefaultMetaURL,
	); err != nil {
		slog.WarnContext(
			ctx,
			"initial github webhook CIDRs refresh failed; keeping startup list",
			"err",
			err,
			"count",
			len(s.WebhookCIDRs()),
		)
	}

	_ = webhookcidrs.StartRefresh(
		ctx,
		s,
		s.WebhookCIDRsPath,
		nil,
		webhookcidrs.DefaultMetaURL,
		webhookcidrs.DefaultRefreshInterval,
	)
}

func (s *Server) startQueueSweep(ctx context.Context) {
	ghClient, hasGitHub := s.runs.(queuesweep.GitHubClient)
	sweepPool, hasPool := s.pool.(queuesweep.Pool)
	if !hasGitHub || !hasPool {
		return
	}

	_ = queuesweep.Start(
		ctx,
		ghClient,
		sweepPool,
		s.queueSweepConfig,
		queuesweep.Options{
			Interval:          queuesweep.DefaultInterval,
			FullSweepInterval: queuesweep.DefaultFullSweepInterval,
			ClaimGrace:        queuesweep.DefaultClaimGrace,
			StrandedTimeout:   queuesweep.DefaultStrandedTimeout,
			Now:               s.currentTime,
		},
	)
}

func (s *Server) queueSweepConfig() queuesweep.ConfigSnapshot {
	now := s.currentTime()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cfg == nil {
		return queuesweep.ConfigSnapshot{Repos: nil, Labels: nil}
	}

	repos := make([]string, 0, len(s.recentRepos))
	for repo, expiresAt := range s.recentRepos {
		if now.After(expiresAt) {
			delete(s.recentRepos, repo)

			continue
		}

		repos = append(repos, repo)
	}

	return queuesweep.ConfigSnapshot{
		Repos:  repos,
		Labels: append([]string(nil), s.cfg.Labels...),
	}
}

func (s *Server) recordRoutedRepo(repo string) {
	if repo == "" || !strings.Contains(repo, "/") {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recentRepos == nil {
		s.recentRepos = make(map[string]time.Time)
	}

	s.recentRepos[repo] = s.currentTime().Add(recentRoutedRepoTTL)
}

func (s *Server) currentTime() time.Time {
	if s.now == nil {
		return clock.System().Now()
	}

	return s.now.Now()
}

// handleWebhook processes GitHub workflow_job and pull_request webhook
// deliveries.
func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	liveConfig := s.configSnapshot()
	if !s.checkWebhookIP(w, r, liveConfig) {
		return
	}

	body, ok := s.readVerifiedBody(w, r, liveConfig)
	if !ok {
		return
	}

	var payload webhookPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		slog.WarnContext(r.Context(), "webhook unmarshal failed", "err", err)
		http.Error(w, "bad request", http.StatusBadRequest)

		return
	}

	event := r.Header.Get(githubEventHeader)
	logger := slog.With(
		"delivery_id",
		r.Header.Get("X-Github-Delivery"),
		"repo",
		payload.Repository.FullName,
		"event",
		event,
		"action",
		string(payload.Action),
	)
	if event == eventPullRequest {
		if payload.Action == webhookActionClosed {
			logger.InfoContext(r.Context(), "webhook received", "pr", payload.PullRequest.Number)
		} else {
			logger.DebugContext(r.Context(), "webhook received", "pr", payload.PullRequest.Number)
		}

		s.handlePullRequestClose(w, r, payload)

		return
	}

	job := payload.WorkflowJob
	logger = logger.With("run_id", job.RunID, "job_id", job.ID)
	matchingLabel := hasLabel(liveConfig.cfg, job.Labels)
	if matchingLabel {
		s.recordRoutedRepo(payload.Repository.FullName)
		logger = logger.With("fast_sweep_ttl", recentRoutedRepoTTL)
	}

	webhookLevel := slog.LevelDebug
	if matchingLabel {
		webhookLevel = slog.LevelInfo
	}

	logger.Log(
		r.Context(),
		webhookLevel,
		"webhook received",
		"labels",
		job.Labels,
		"runner",
		job.RunnerName,
		"runner_id",
		job.RunnerID,
		"status",
		job.Status,
		"conclusion",
		job.Conclusion,
	)

	switch payload.Action {
	case webhookActionQueued:
		s.dispatchJob(w, r, payload, liveConfig, logger)
	case webhookActionInProgress, webhookActionCompleted:
		s.handleWorkflowJobProgress(payload, liveConfig)
		w.WriteHeader(http.StatusNoContent)
	case webhookActionClosed:
		// A pull_request close is handled above via the event header and returns
		// before this switch. A workflow_job delivery never carries this action, so
		// reaching here is a no-op.
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) handleWorkflowJobProgress(payload webhookPayload, liveConfig serverConfig) {
	job := payload.WorkflowJob
	s.releaseReservationIfPoolJob(liveConfig.cfg, payload.Repository.FullName, job)
	if payload.Action == webhookActionInProgress {
		s.pool.JobStarted(job.ID)
		if hostedload.IsHostedMacOSJob(job.Labels, liveConfig.cfg.Labels) {
			s.hostedTracker.MarkInProgress(job.ID)
		}

		return
	}

	s.hostedTracker.MarkCompleted(job.ID)
	if job.Conclusion == "cancelled" || job.Conclusion == "skipped" {
		s.pool.CancelRun(job.ID)
	} else {
		s.pool.JobCompleted(job.ID)
	}
}

// handlePullRequestClose cancels the CI runs a pull request leaves in flight when
// it merges or closes. GitHub cancels an in-progress run only when a newer run
// enters the same concurrency group, which a merge or close never does, so an
// admin-merged pull request otherwise keeps its gates running and its pool slot
// held. Selecting runs by the pull request head sha never touches the merge
// commit's run on the default branch, which carries a different sha. The work is
// best-effort: any failure is logged and the webhook still returns 204 so GitHub
// does not retry a partial cancel.
func (s *Server) handlePullRequestClose(
	w http.ResponseWriter,
	r *http.Request,
	payload webhookPayload,
) {
	ctx := r.Context()
	if payload.Action != webhookActionClosed {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	repo := payload.Repository.FullName
	headSHA := payload.PullRequest.Head.SHA
	if repo == "" || headSHA == "" {
		slog.WarnContext(
			ctx,
			"pull_request closed webhook missing repo or head sha",
			"repo",
			repo,
			"pr",
			payload.PullRequest.Number,
		)
		w.WriteHeader(http.StatusNoContent)

		return
	}

	if s.runs == nil {
		slog.WarnContext(
			ctx,
			"pull_request closed but no run canceller wired; skipping",
			"repo",
			repo,
			"pr",
			payload.PullRequest.Number,
		)
		w.WriteHeader(http.StatusNoContent)

		return
	}

	// Ack immediately and cancel on a detached context, so a slow GitHub API
	// sequence is not aborted when GitHub closes the webhook delivery at its
	// deadline. Cancellation is idempotent, so a redelivered close is harmless.
	// WithoutCancel keeps the request's log values while dropping its cancellation.
	bg := context.WithoutCancel(ctx)
	pr := payload.PullRequest.Number
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				slog.ErrorContext(
					bg,
					"panic cancelling closed pull request runs",
					"err",
					fmt.Errorf("panic: %v", rec),
					"repo",
					repo,
					"pr",
					pr,
					"head_sha",
					headSHA,
				)
			}
		}()
		s.cancelClosedPullRequestRuns(bg, repo, headSHA, pr)
	}()
	w.WriteHeader(http.StatusNoContent)
}

// cancelClosedPullRequestRuns cancels a closed pull request's in-flight runs on a
// context bounded by pullRequestCancelTimeout. It logs the outcome; a failure to
// cancel one or more runs is logged at warn, since the webhook has already been
// acked and there is no delivery to fail.
func (s *Server) cancelClosedPullRequestRuns(ctx context.Context, repo, headSHA string, pr int) {
	ctx, cancel := context.WithTimeout(ctx, pullRequestCancelTimeout)
	defer cancel()
	cancelled, err := s.runs.CancelActiveRunsForHeadSHA(ctx, repo, headSHA)
	if err != nil {
		slog.WarnContext(
			ctx,
			"cancel in-flight runs for closed pull request failed",
			"err",
			err,
			"repo",
			repo,
			"pr",
			pr,
			"head_sha",
			headSHA,
			"cancelled",
			cancelled,
		)

		return
	}

	slog.InfoContext(
		ctx,
		"cancelled in-flight runs for closed pull request",
		"repo",
		repo,
		"pr",
		pr,
		"head_sha",
		headSHA,
		"cancelled",
		cancelled,
	)
}

func (s *Server) readVerifiedBody(
	w http.ResponseWriter,
	r *http.Request,
	liveConfig serverConfig,
) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		slog.WarnContext(r.Context(), "webhook body read error", "err", err)
		http.Error(w, "read error", http.StatusBadRequest)

		return nil, false
	}

	sig := r.Header.Get("X-Hub-Signature-256")
	if !verifySignature(liveConfig.webhookKey, body, sig) {
		slog.InfoContext(r.Context(), "webhook rejected", "reason", "bad signature")
		http.Error(w, "unauthorized", http.StatusUnauthorized)

		return nil, false
	}

	return body, true
}

func (s *Server) dispatchJob(
	w http.ResponseWriter,
	r *http.Request,
	payload webhookPayload,
	liveConfig serverConfig,
	logger *slog.Logger,
) {
	ctx := r.Context()
	repo := payload.Repository.FullName
	if !hasLabel(liveConfig.cfg, payload.WorkflowJob.Labels) {
		logger.DebugContext(ctx, "webhook ignored", "reason", "no matching label")
		w.WriteHeader(http.StatusNoContent)

		return
	}

	if _, resolved := liveConfig.cfg.ResolveImage("", ""); !resolved {
		logger.WarnContext(ctx, "pool job ignored", "reason", "missing default image")
		w.WriteHeader(http.StatusNoContent)

		return
	}

	job := runnerpool.Job{
		Repo:  repo,
		JobID: payload.WorkflowJob.ID,
		RunID: payload.WorkflowJob.RunID,
	}
	var enqueueErr error
	added := true
	if dedupePool, ok := s.pool.(queuesweep.Pool); ok {
		added, enqueueErr = dedupePool.EnqueueIfAbsent(ctx, job)
	} else {
		enqueueErr = s.pool.Enqueue(ctx, job)
	}

	if enqueueErr != nil {
		logger.ErrorContext(ctx, "runner pool enqueue failed", "err", enqueueErr)
		http.Error(w, "pool unavailable", http.StatusServiceUnavailable)

		return
	}

	s.releaseReservation(repo, payload.WorkflowJob.RunID)

	if added {
		logger.InfoContext(ctx, "runner pool enqueued job")
	} else {
		logger.InfoContext(ctx, "runner pool ignored duplicate job")
	}

	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) handleCapacity(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// /capacity is intentionally public. It returns only a coarse availability
	// boolean and takes no action, so any consumer can probe it with no per-repo
	// secret, which lets swift-makefile route every consumer to the pool from one
	// place. The webhook that actually provisions runners stays HMAC-guarded, and
	// /status stays bearer-guarded because it exposes worker internals.
	repo := r.URL.Query().Get("repo")
	runID := parseRunID(r.URL.Query().Get("run_id"))
	macos := r.URL.Query().Get("os")
	xcode := r.URL.Query().Get("xcode")
	slog.DebugContext(
		r.Context(),
		"capacity request",
		"repo",
		repo,
		"run_id",
		runID,
		"os",
		macos,
		"xcode",
		xcode,
	)
	liveConfig := s.configSnapshot()
	// hosted_free reports whether the account is below its GitHub-hosted macOS
	// concurrency limit, so a consumer can spill to hosted runners even when the
	// pool cannot serve the image. A non-positive limit means unbounded, so it is
	// always free. Compute it once and include it in both responses below.
	limit := liveConfig.cfg.HostedMacOSConcurrencyLimit
	hostedFree := limit <= 0 || s.hostedTracker.Count() < limit
	// Available only when the requested image resolves to the exact image the
	// pool is running. The pool warms every VM on cfg.Tart.BaseImage, so a
	// mappable-but-different tag cannot be served and must route to hosted.
	tag, ok := liveConfig.cfg.ResolveImage(macos, xcode)
	snapshot := s.pool.Snapshot()
	if !ok || tag != liveConfig.cfg.Tart.BaseImage {
		writeJSON(
			w,
			capacityResponse{
				Available:  false,
				HostedFree: hostedFree,
				Healthy:    snapshot.Healthy,
				Warming:    snapshot.Warming,
			},
		)

		return
	}

	available := s.checkAndReserveCapacity(
		snapshot,
		s.pool.Ready(),
		repo,
		runID,
		s.hasValidCapacityAuth(r),
	)
	if available {
		s.recordRoutedRepo(repo)
	}

	writeJSON(
		w,
		capacityResponse{
			Available:  available,
			HostedFree: hostedFree,
			Healthy:    snapshot.Healthy,
			Warming:    snapshot.Warming,
		},
	)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if !s.checkBearerToken(w, r) {
		return
	}

	var resp statusResponse
	resp.Snapshot, resp.Workers = s.pool.Status(r.Context())
	if s.stats != nil {
		resp.HostStats = s.stats.Latest()
	}

	writeJSON(w, resp)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(r.Context(), "healthz")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func hasLabel(cfg *config.Config, jobLabels []string) bool {
	for _, jobLabel := range jobLabels {
		for _, serverLabel := range cfg.Labels {
			if strings.EqualFold(jobLabel, serverLabel) {
				return true
			}
		}
	}

	return false
}

func (s *Server) initCASFromConfig() {
	if s.casHandler != nil || s.cfg == nil {
		return
	}

	if s.cfg.CAS.Enabled != nil && !*s.cfg.CAS.Enabled {
		return
	}

	if s.cfg.CAS.Dir == "" {
		return
	}

	store, err := cas.NewStore(s.cfg.CAS.Dir)
	if err != nil {
		slog.Error("init cas store failed", "err", err, "dir", s.cfg.CAS.Dir)
		s.casInitErr = fmt.Errorf("init cas store: %w", err)

		return
	}

	if err := store.ConfigureStorage(
		s.cfg.CAS.MaxBytes,
		time.Duration(s.cfg.CAS.EvictionInterval),
		s.cfg.CAS.RepositoryBytes,
	); err != nil {
		s.casInitErr = fmt.Errorf("configure cache storage: %w", err)
		return
	}

	tokens, err := readCacheTokens(s.cfg.CAS.ClientTokens, s.capacityToken)
	if err != nil {
		s.casInitErr = err
		return
	}

	s.casTokens = tokens
	s.casStore = store
	WithCAS(cas.NewHTTPHandler(store))(s)
	// Only the main listener behind cloudflared serves metrics. The LAN
	// listener shares the counters but only serves compiler requests.
	s.mux.Handle(
		"GET /cas/metrics",
		s.RequireBearer(
			http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Cache-Control", "no-store")
				writeJSON(w, store.Metrics(req.Context()))
			}),
		),
	)
}

func (s *Server) startCAS(
	ctx context.Context,
	shutdownTimeout time.Duration,
) (<-chan error, error) {
	if s.casInitErr != nil {
		return nil, s.casInitErr
	}

	if s.casStore != nil && s.cfg != nil {
		_ = s.casStore.StartEvictionLoop(
			ctx,
			s.cfg.CAS.MaxBytes,
			time.Duration(s.cfg.CAS.EvictionInterval),
		)
	}

	if s.cfg == nil || s.cfg.CAS.ListenAddr == "" || s.casHandler == nil {
		return nil, nil
	}

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", s.cfg.CAS.ListenAddr)
	if err != nil {
		slog.ErrorContext(ctx, "cas lan listen failed", "err", err, "addr", s.cfg.CAS.ListenAddr)
		return nil, fmt.Errorf("listen cas %q: %w", s.cfg.CAS.ListenAddr, err)
	}

	errCh := make(chan error, 1)
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicErr := &httpPanicError{message: fmt.Sprintf("panic: %v", rec)}
				slog.ErrorContext(ctx, "cas lan server panic recovered", "err", panicErr)
				errCh <- panicErr
			}
		}()
		slog.InfoContext(ctx, "cas lan server listening", "addr", listener.Addr().String())
		errCh <- Serve(ctx, listener, s.cacheAccess(), nil, casHTTPTimeout, shutdownTimeout)
	}()

	return errCh, nil
}

func (s *Server) checkBearerToken(w http.ResponseWriter, r *http.Request) bool {
	liveConfig := s.configSnapshot()
	if len(liveConfig.capacityToken) == 0 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}

	const bearerPrefix = "Bearer "
	auth := r.Header.Get("Authorization")
	if len(auth) < len(bearerPrefix) || !strings.EqualFold(auth[:len(bearerPrefix)], bearerPrefix) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}

	provided := []byte(auth[len(bearerPrefix):])
	if subtle.ConstantTimeCompare(provided, liveConfig.capacityToken) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}

	return true
}

func (s *Server) checkWebhookIP(
	w http.ResponseWriter,
	r *http.Request,
	liveConfig serverConfig,
) bool {
	if len(liveConfig.webhookCIDRs) == 0 {
		return true
	}

	ipStr := webhookClientIP(r)
	ip := net.ParseIP(ipStr)
	if ip == nil {
		slog.WarnContext(r.Context(), "webhook: unparseable client IP", "raw", ipStr)
		http.Error(w, "forbidden", http.StatusForbidden)

		return false
	}

	for _, cidr := range liveConfig.webhookCIDRs {
		if cidr.Contains(ip) {
			return true
		}
	}

	slog.WarnContext(r.Context(), "webhook: client IP not in allowlist", "ip", ipStr)
	http.Error(w, "forbidden", http.StatusForbidden)

	return false
}

func webhookClientIP(r *http.Request) string {
	if ip := r.Header.Get("Cf-Connecting-Ip"); ip != "" {
		return ip
	}

	if ip := r.Header.Get("True-Client-Ip"); ip != "" {
		return ip
	}

	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}

	return host
}

type jsonResponse interface {
	capacityResponse | statusResponse | cas.Metrics
}

func writeJSON[T jsonResponse](w http.ResponseWriter, payload T) {
	body, err := json.Marshal(payload)
	if err != nil {
		slog.Error("marshal failed", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)

		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func verifySignature(secret []byte, body []byte, sigHeader string) bool {
	const prefix = "sha256="
	if !strings.HasPrefix(sigHeader, prefix) {
		return false
	}

	sig, err := hex.DecodeString(sigHeader[len(prefix):])
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(body)
	expected := mac.Sum(nil)

	return hmac.Equal(expected, sig)
}
