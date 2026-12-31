package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"goodkind.io/gha-mac-broker/internal/cas"
	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/hostedload"
	"goodkind.io/gha-mac-broker/internal/hoststats"
	"goodkind.io/gha-mac-broker/internal/runnerpool"
)

type testPool struct {
	mu         sync.Mutex
	ready      bool
	enqueueErr error
	enqueued   []runnerpool.Job
	started    []int64
	completed  []int64
	cancelled  []int64
	snapshot   runnerpool.Snapshot
	workers    []runnerpool.WorkerView
	prepare    func(string, int64, time.Time)
}

func (p *testPool) PrepareRunner(repo string, runID int64, expires time.Time) {
	if p.prepare != nil {
		p.prepare(repo, runID, expires)
	}
}

type blockingWebhookBody struct {
	body        []byte
	readStarted chan struct{}
	release     chan struct{}
	once        sync.Once
	offset      int
}

func (b *blockingWebhookBody) Read(p []byte) (int, error) {
	b.once.Do(func() {
		close(b.readStarted)
		<-b.release
	})
	if b.offset >= len(b.body) {
		return 0, io.EOF
	}

	n := copy(p, b.body[b.offset:])
	b.offset += n

	return n, nil
}

func (b *blockingWebhookBody) Close() error {
	return nil
}

func (p *testPool) Enqueue(_ context.Context, job runnerpool.Job) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.enqueueErr != nil {
		return p.enqueueErr
	}

	p.enqueued = append(p.enqueued, job)

	return nil
}

func (p *testPool) Ready() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.ready
}

func (p *testPool) Snapshot() runnerpool.Snapshot {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.snapshot
}

func (p *testPool) Status(_ context.Context) (runnerpool.Snapshot, []runnerpool.WorkerView) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.snapshot, append([]runnerpool.WorkerView(nil), p.workers...)
}

func (p *testPool) JobStarted(jobID int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.started = append(p.started, jobID)
}

func (p *testPool) JobCompleted(jobID int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.completed = append(p.completed, jobID)
}

func (p *testPool) CancelRun(jobID int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cancelled = append(p.cancelled, jobID)
}

func (p *testPool) Jobs() []runnerpool.Job {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]runnerpool.Job(nil), p.enqueued...)
}

type fakeStatsProvider struct {
	sample hoststats.Sample
}

func (f *fakeStatsProvider) Latest() hoststats.Sample {
	return f.sample
}

var testSecret = []byte("test-secret")

var testCapacityToken = []byte("test-capacity-token")

func newTestConfig() *config.Config {
	return &config.Config{
		ListenAddr:  ":8080",
		RunnerCount: 3,
		MaxIdle:     config.Duration(2),
		MaxAge:      config.Duration(24),
		App: config.AppConfig{
			AppID:             "1",
			PrivateKeyPath:    "/tmp/key",
			WebhookSecretPath: "/tmp/secret",
			CapacityTokenPath: "",
			WebhookCIDRsPath:  "",
		},
		Tart: config.TartConfig{
			Binary:       "tart",
			GoldenImage:  "",
			BaseImage:    config.DefaultBaseImage,
			WarmBudget:   2,
			GoldenBudget: 3,
			Images: []config.ImageMapping{
				{MacOS: "tahoe", Xcode: "26.5", Tag: config.DefaultBaseImage},
			},
			VMNamePrefix:     "gha",
			CacheDir:         "",
			FastPull:         nil,
			FastPullDir:      "",
			FastPullParallel: 0,
		},
		Labels: []string{"self-hosted", "macOS"},
	}
}

func signBody(body []byte) string {
	mac := hmac.New(sha256.New, testSecret)
	_, _ = mac.Write(body)

	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func webhookBody(action string, repo string, labels []string, runID int64) []byte {
	return webhookBodyWithJobID(action, repo, labels, runID, 7000+runID)
}

func webhookBodyWithJobID(
	action string,
	repo string,
	labels []string,
	runID int64,
	jobID int64,
) []byte {
	return webhookBodyWithConclusion(action, repo, labels, runID, jobID, "")
}

func webhookBodyWithConclusion(
	action string,
	repo string,
	labels []string,
	runID int64,
	jobID int64,
	conclusion string,
) []byte {
	payload := webhookPayload{
		Action:     webhookAction(action),
		Repository: webhookRepo{FullName: repo},
		WorkflowJob: webhookJobField{
			ID:         jobID,
			Labels:     labels,
			RunID:      runID,
			Status:     action,
			Conclusion: conclusion,
			RunnerName: "",
			RunnerID:   0,
		},
	}
	body, _ := json.Marshal(payload)

	return body
}

func postWebhook(t *testing.T, srv *Server, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-Hub-Signature-256", signBody(body))
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	return w
}

func capacityRequest(t *testing.T, srv *Server, target string) capacityResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer test-capacity-token")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("capacity status = %d, want 200", w.Code)
	}

	var resp capacityResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	return resp
}

func TestVerifySignatureValid(t *testing.T) {
	body := []byte(`{"action":"queued"}`)
	sig := signBody(body)
	if !verifySignature(testSecret, body, sig) {
		t.Fatal("expected valid signature to pass")
	}
}

func TestVerifySignatureBadHex(t *testing.T) {
	body := []byte(`{"action":"queued"}`)
	if verifySignature(testSecret, body, "sha256=notvalidhex!") {
		t.Fatal("expected bad hex to fail")
	}
}

func TestVerifySignatureWrongPrefix(t *testing.T) {
	body := []byte(`{"action":"queued"}`)
	mac := hmac.New(sha256.New, testSecret)
	_, _ = mac.Write(body)
	if verifySignature(testSecret, body, "md5="+hex.EncodeToString(mac.Sum(nil))) {
		t.Fatal("expected non-sha256 prefix to fail")
	}
}

func TestVerifySignatureWrongSecret(t *testing.T) {
	body := []byte(`{"action":"queued"}`)
	mac := hmac.New(sha256.New, []byte("other-secret"))
	_, _ = mac.Write(body)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if verifySignature(testSecret, body, sig) {
		t.Fatal("expected wrong-secret signature to fail")
	}
}

func TestWebhookBadSignatureReturns401(t *testing.T) {
	srv := New(testSecret, newTestConfig(), nil, nil, &testPool{}, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"self-hosted"}, 42)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-Hub-Signature-256", "sha256=badbadbadbad")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", w.Code)
	}
}

func TestPoolCompletionRestartsFastSweepAfterLongBuild(t *testing.T) {
	t.Parallel()
	synctest.Test(
		t,
		func(t *testing.T) {
			srv := New(
				testSecret,
				newTestConfig(),
				nil,
				nil,
				&testPool{ready: true},
				hostedload.NewTracker(),
				nil,
			)
			capacityRequest(t, srv, "/capacity?repo=owner/self-hosted")
			if got := srv.queueSweepConfig().Repos; !slices.Equal(
				got,
				[]string{"owner/self-hosted"},
			) {
				t.Fatalf("initial fast sweep repositories = %v", got)
			}

			<-time.After(recentRoutedRepoTTL + time.Second)
			if got := srv.queueSweepConfig().Repos; len(got) != 0 {
				t.Fatalf("expired routes = %v", got)
			}

			for _, label := range []string{"ubuntu-latest", "self-hosted"} {
				body := webhookBodyWithConclusion(
					"completed",
					"owner/"+label,
					[]string{label},
					42,
					1007,
					"success",
				)
				if status := postWebhook(t, srv, body).Code; status != http.StatusNoContent {
					t.Fatalf("completion returned %d", status)
				}
			}

			if got := srv.queueSweepConfig().Repos; !slices.Equal(
				got,
				[]string{"owner/self-hosted"},
			) {
				t.Fatalf("fast sweep repositories = %v", got)
			}
		},
	)
}

func TestWebhookReportsJobStateToPool(t *testing.T) {
	const jobID = 1001
	for _, tc := range []struct {
		action     string
		conclusion string
		started    []int64
		completed  []int64
		cancelled  []int64
	}{
		{action: "in_progress", started: []int64{jobID}},
		{action: "completed", conclusion: "cancelled", cancelled: []int64{jobID}},
		{action: "completed", conclusion: "skipped", cancelled: []int64{jobID}},
		{action: "completed", conclusion: "success", completed: []int64{jobID}},
		{action: "completed", conclusion: "failure", completed: []int64{jobID}},
		{action: "completed", completed: []int64{jobID}},
	} {
		t.Run(
			tc.action+"/"+tc.conclusion,
			func(t *testing.T) {
				pool := &testPool{}
				srv := New(
					testSecret,
					newTestConfig(),
					nil,
					nil,
					pool,
					hostedload.NewTracker(),
					nil,
				)
				body := webhookBodyWithConclusion(
					tc.action,
					"owner/repo",
					[]string{"self-hosted"},
					42,
					jobID,
					tc.conclusion,
				)
				w := postWebhook(t, srv, body)
				if w.Code != http.StatusNoContent {
					t.Fatalf("status = %d, want 204", w.Code)
				}

				if got := len(pool.Jobs()); got != 0 {
					t.Fatalf("enqueued jobs = %d, want 0", got)
				}

				if !slices.Equal(pool.started, tc.started) {
					t.Fatalf("started jobs = %v, want %v", pool.started, tc.started)
				}

				if !slices.Equal(pool.completed, tc.completed) {
					t.Fatalf("completed jobs = %v, want %v", pool.completed, tc.completed)
				}

				if !slices.Equal(pool.cancelled, tc.cancelled) {
					t.Fatalf("cancelled jobs = %v, want %v", pool.cancelled, tc.cancelled)
				}
			},
		)
	}
}

func TestWebhookQueuedEnqueuesJobForAnyRepoWithMatchingLabel(t *testing.T) {
	pool := &testPool{}
	srv := New(testSecret, newTestConfig(), nil, nil, pool, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "other/repo", []string{"self-hosted"}, 99)
	w := postWebhook(t, srv, body)
	if w.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for matching pool label, got %d", w.Code)
	}

	jobs := pool.Jobs()
	if len(jobs) != 1 {
		t.Fatalf("enqueued jobs = %+v, want one", jobs)
	}

	want := runnerpool.Job{Repo: "other/repo", JobID: 7099, RunID: 99}
	if jobs[0] != want {
		t.Fatalf("enqueued job = %+v, want %+v", jobs[0], want)
	}
}

func TestWebhookNoMatchingLabelReturns204(t *testing.T) {
	pool := &testPool{}
	srv := New(testSecret, newTestConfig(), nil, nil, pool, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"ubuntu-latest"}, 99)
	w := postWebhook(t, srv, body)
	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204 when no label matches, got %d", w.Code)
	}

	if got := len(pool.Jobs()); got != 0 {
		t.Fatalf("enqueued jobs = %d, want 0", got)
	}
}

func TestWebhookQueuedEnqueuesJobAndReturns202(t *testing.T) {
	pool := &testPool{}
	srv := New(testSecret, newTestConfig(), nil, nil, pool, hostedload.NewTracker(), nil)
	body := webhookBodyWithJobID("queued", "owner/repo", []string{"self-hosted"}, 7, 1007)
	w := postWebhook(t, srv, body)
	if w.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", w.Code)
	}

	jobs := pool.Jobs()
	if len(jobs) != 1 {
		t.Fatalf("enqueued jobs = %+v, want one", jobs)
	}

	want := runnerpool.Job{Repo: "owner/repo", JobID: 1007, RunID: 7}
	if jobs[0] != want {
		t.Fatalf("enqueued job = %+v, want %+v", jobs[0], want)
	}
}

func TestWebhookQueuedReturns503WhenEnqueueFails(t *testing.T) {
	pool := &testPool{enqueueErr: errors.New("pool shutting down")}
	srv := New(testSecret, newTestConfig(), nil, nil, pool, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"self-hosted"}, 7)
	w := postWebhook(t, srv, body)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", w.Code)
	}
}

func TestWebhookQueuedWithUnresolvedDefaultImageReturns204(t *testing.T) {
	cfg := newTestConfig()
	cfg.Tart.Images = nil
	cfg.Tart.BaseImage = "docker.io/library/alpine:latest"
	pool := &testPool{}
	srv := New(testSecret, cfg, nil, nil, pool, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"self-hosted"}, 7)
	w := postWebhook(t, srv, body)
	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}

	if got := len(pool.Jobs()); got != 0 {
		t.Fatalf("enqueued jobs = %d, want 0", got)
	}
}

func TestWebhookUsesSingleConfigSnapshotDuringRequest(t *testing.T) {
	pool := &testPool{}
	allowed := []*net.IPNet{mustParseCIDR(t, "192.30.252.0/22")}
	srv := New(testSecret, newTestConfig(), nil, allowed, pool, hostedload.NewTracker(), nil)
	body := webhookBodyWithJobID("queued", "owner/repo", []string{"self-hosted"}, 7, 1007)
	blockingBody := &blockingWebhookBody{
		body:        body,
		readStarted: make(chan struct{}),
		release:     make(chan struct{}),
	}
	req := httptest.NewRequest(http.MethodPost, "/webhook", nil)
	req.Body = blockingBody
	req.Header.Set("X-Hub-Signature-256", signBody(body))
	req.Header.Set("CF-Connecting-IP", "192.30.252.1")
	w := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeHTTP(w, req)
	}()

	select {
	case <-blockingBody.readStarted:
	case <-time.After(time.Second):
		t.Fatal("webhook body read did not start")
	}

	reloadedConfig := newTestConfig()
	reloadedConfig.Labels = []string{"other-label"}
	srv.Reconfigure(
		[]byte("rotated-secret"),
		reloadedConfig,
		nil,
		[]*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")},
	)
	close(blockingBody.release)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("webhook request did not finish")
	}

	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", w.Code)
	}

	jobs := pool.Jobs()
	if len(jobs) != 1 {
		t.Fatalf("enqueued jobs = %+v, want one", jobs)
	}

	want := runnerpool.Job{Repo: "owner/repo", JobID: 1007, RunID: 7}
	if jobs[0] != want {
		t.Fatalf("enqueued job = %+v, want %+v", jobs[0], want)
	}
}

func TestWebhookNonPostMethodReturns405(t *testing.T) {
	srv := New(testSecret, newTestConfig(), nil, nil, &testPool{}, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"self-hosted"}, 42)

	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		req := httptest.NewRequest(method, "/webhook", strings.NewReader(string(body)))
		req.Header.Set("X-Hub-Signature-256", signBody(body))
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405 for %s, got %d", method, w.Code)
		}
	}
}

func TestCapacityAvailableForAnyRepo(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: true},
		hostedload.NewTracker(),
		nil,
	)
	resp := capacityRequest(t, srv, "/capacity?repo=other/repo&run_id=1")
	if !resp.Available {
		t.Fatal("expected available=true for any repo when runner pool is ready")
	}
}

func TestCapacityAvailableUsesPoolReadiness(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: true},
		hostedload.NewTracker(),
		nil,
	)
	resp := capacityRequest(t, srv, "/capacity?repo=owner/repo&os=tahoe&xcode=26.5")
	if !resp.Available {
		t.Fatal("expected available=true when runner pool is ready")
	}
}

func TestCapacityUnmappedImageReturnsUnavailable(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: true},
		hostedload.NewTracker(),
		nil,
	)
	resp := capacityRequest(t, srv, "/capacity?repo=owner/repo&os=tahoe&xcode=raw")
	if resp.Available {
		t.Fatal("expected available=false for unmapped image")
	}
}

func TestCapacityNotAvailableWhenPoolNotReady(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: false},
		hostedload.NewTracker(),
		nil,
	)
	resp := capacityRequest(t, srv, "/capacity?repo=owner/repo")
	if resp.Available {
		t.Fatal("expected available=false when runner pool is not ready")
	}
}

func TestCapacityPublicNoHeaderReturns200(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: true},
		hostedload.NewTracker(),
		nil,
	)
	req := httptest.NewRequest(http.MethodGet, "/capacity?repo=owner/repo&run_id=10", nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 with no auth header (capacity is public), got %d", w.Code)
	}
}

func TestCapacityPublicIgnoresWrongToken(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: true},
		hostedload.NewTracker(),
		nil,
	)
	req := httptest.NewRequest(http.MethodGet, "/capacity?repo=owner/repo&run_id=11", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 with a wrong token (capacity is public), got %d", w.Code)
	}
}

func TestCapacityReturns200AndAvailable(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{ready: true},
		hostedload.NewTracker(),
		nil,
	)
	resp := capacityRequest(t, srv, "/capacity")
	if !resp.Available {
		t.Fatal("expected available=true when runner pool is ready")
	}
}

func TestCapacityHostedFree(t *testing.T) {
	t.Run(
		"free when in-progress count is below the limit",
		func(t *testing.T) {
			cfg := newTestConfig()
			cfg.HostedMacOSConcurrencyLimit = 2
			tracker := hostedload.NewTracker()
			srv := New(
				testSecret,
				cfg,
				testCapacityToken,
				nil,
				&testPool{ready: true},
				tracker,
				nil,
			)
			tracker.MarkInProgress(1)
			resp := capacityRequest(t, srv, "/capacity")
			if !resp.Available {
				t.Fatal("expected available=true when runner pool is ready")
			}

			if !resp.HostedFree {
				t.Fatal("expected hosted_free=true when count is below the limit")
			}
		},
	)

	t.Run(
		"not free when in-progress count reaches the limit",
		func(t *testing.T) {
			cfg := newTestConfig()
			cfg.HostedMacOSConcurrencyLimit = 2
			tracker := hostedload.NewTracker()
			srv := New(
				testSecret,
				cfg,
				testCapacityToken,
				nil,
				&testPool{ready: true},
				tracker,
				nil,
			)
			tracker.MarkInProgress(1)
			tracker.MarkInProgress(2)
			resp := capacityRequest(t, srv, "/capacity")
			if resp.HostedFree {
				t.Fatal("expected hosted_free=false when count is at the limit")
			}
		},
	)

	t.Run(
		"free regardless of count when the limit is non-positive",
		func(t *testing.T) {
			cfg := newTestConfig()
			cfg.HostedMacOSConcurrencyLimit = 0
			tracker := hostedload.NewTracker()
			srv := New(
				testSecret,
				cfg,
				testCapacityToken,
				nil,
				&testPool{ready: true},
				tracker,
				nil,
			)
			tracker.MarkInProgress(1)
			tracker.MarkInProgress(2)
			tracker.MarkInProgress(3)
			resp := capacityRequest(t, srv, "/capacity")
			if !resp.HostedFree {
				t.Fatal("expected hosted_free=true when the limit is non-positive")
			}
		},
	)

	t.Run(
		"spill case reports hosted_free even when unavailable",
		func(t *testing.T) {
			cfg := newTestConfig()
			cfg.HostedMacOSConcurrencyLimit = 2
			tracker := hostedload.NewTracker()
			srv := New(
				testSecret,
				cfg,
				testCapacityToken,
				nil,
				&testPool{ready: true},
				tracker,
				nil,
			)
			resp := capacityRequest(t, srv, "/capacity?os=tahoe&xcode=raw")
			if resp.Available {
				t.Fatal("expected available=false for an unmapped image")
			}

			if !resp.HostedFree {
				t.Fatal("expected hosted_free=true in the unavailable spill response")
			}
		},
	)
}

func TestStatusRequiresBearerTokenAndReturnsPoolViews(t *testing.T) {
	activeJob := false
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			RunnerCount: 2,
			Idle:        1,
			Busy:        1,
			Queued:      0,
			Healthy:     true,
			Ready:       true,
		},
		workers: []runnerpool.WorkerView{
			{
				Index:          0,
				VM:             "vm-busy",
				Phase:          "busy",
				RunID:          42,
				BindAgeSeconds: 120,
				ActiveJob:      &activeJob,
				LastError:      "",
			},
			{
				Index:          1,
				VM:             "vm-idle",
				Phase:          "idle",
				RunID:          0,
				BindAgeSeconds: 0,
				ActiveJob:      nil,
				LastError:      "",
			},
		},
	}
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		pool,
		hostedload.NewTracker(),
		nil,
	)

	unauthorizedReq := httptest.NewRequest(http.MethodGet, "/status", nil)
	unauthorizedRecorder := httptest.NewRecorder()
	srv.ServeHTTP(unauthorizedRecorder, unauthorizedReq)
	if unauthorizedRecorder.Code != http.StatusUnauthorized {
		t.Fatalf("status without token = %d, want 401", unauthorizedRecorder.Code)
	}

	authorizedReq := httptest.NewRequest(http.MethodGet, "/status", nil)
	authorizedReq.Header.Set("Authorization", "Bearer test-capacity-token")
	authorizedRecorder := httptest.NewRecorder()
	srv.ServeHTTP(authorizedRecorder, authorizedReq)
	if authorizedRecorder.Code != http.StatusOK {
		t.Fatalf("status with token = %d, want 200", authorizedRecorder.Code)
	}

	var resp statusResponse
	if err := json.Unmarshal(authorizedRecorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal status response: %v", err)
	}

	if resp.Snapshot.Busy != 1 {
		t.Fatalf("status busy = %d, want 1", resp.Snapshot.Busy)
	}

	if len(resp.Workers) != 2 {
		t.Fatalf("status workers = %+v, want 2 workers", resp.Workers)
	}

	if resp.Workers[0].Phase != "busy" {
		t.Fatalf("status worker phase = %q, want busy", resp.Workers[0].Phase)
	}

	if resp.Workers[0].ActiveJob == nil {
		t.Fatal("status worker active job = nil, want false")
	}

	if *resp.Workers[0].ActiveJob {
		t.Fatal("status worker active job = true, want false")
	}
}

func TestStatusIncludesHostStatsFromProvider(t *testing.T) {
	sampledAt := time.Date(2026, 7, 11, 12, 0, 0, 0, time.UTC)
	fakeStats := &fakeStatsProvider{
		sample: hoststats.Sample{
			Host: hoststats.Host{
				IdlePct: 42.5,
			},
			Inventory: hoststats.Inventory{
				Busy: 3,
			},
			SampledAt: sampledAt,
		},
	}
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			RunnerCount: 2,
			Idle:        1,
			Busy:        1,
		},
	}
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		pool,
		hostedload.NewTracker(),
		fakeStats,
	)

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer test-capacity-token")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status with token = %d, want 200", w.Code)
	}

	var resp statusResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal status response: %v", err)
	}

	if resp.Snapshot.Busy != 1 {
		t.Fatalf("status snapshot busy = %d, want 1", resp.Snapshot.Busy)
	}

	if resp.HostStats.Host.IdlePct != 42.5 {
		t.Fatalf("status host_stats.host.idle_pct = %v, want 42.5", resp.HostStats.Host.IdlePct)
	}

	if resp.HostStats.Inventory.Busy != 3 {
		t.Fatalf("status host_stats.inventory.busy = %d, want 3", resp.HostStats.Inventory.Busy)
	}

	if !resp.HostStats.SampledAt.Equal(sampledAt) {
		t.Fatalf("status host_stats.sampled_at = %v, want %v", resp.HostStats.SampledAt, sampledAt)
	}
}

func TestStatusNilStatsProviderOmitsHostStats(t *testing.T) {
	pool := &testPool{ready: true}
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		pool,
		hostedload.NewTracker(),
		nil,
	)

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer test-capacity-token")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status with nil stats provider = %d, want 200", w.Code)
	}

	var resp statusResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal status response: %v", err)
	}

	if resp.HostStats.Host.IdlePct != 0 {
		t.Fatalf(
			"status host_stats.host.idle_pct = %v, want zero value",
			resp.HostStats.Host.IdlePct,
		)
	}
}

func mustParseCIDR(t *testing.T, cidr string) *net.IPNet {
	t.Helper()
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		t.Fatalf("ParseCIDR(%q): %v", cidr, err)
	}

	return ipNet
}

func TestWebhookDisallowedIPReturns403(t *testing.T) {
	allowed := []*net.IPNet{mustParseCIDR(t, "192.30.252.0/22")}
	srv := New(testSecret, newTestConfig(), nil, allowed, &testPool{}, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"self-hosted"}, 99)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-Hub-Signature-256", signBody(body))
	req.Header.Set("CF-Connecting-IP", "1.2.3.4")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed IP via CF-Connecting-IP, got %d", w.Code)
	}
}

func TestWebhookAllowedIPProceedsToHMAC(t *testing.T) {
	allowed := []*net.IPNet{mustParseCIDR(t, "192.30.252.0/22")}
	srv := New(testSecret, newTestConfig(), nil, allowed, &testPool{}, hostedload.NewTracker(), nil)
	body := webhookBody("queued", "owner/repo", []string{"self-hosted"}, 99)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-Hub-Signature-256", "sha256=badbadbadbad")
	req.Header.Set("CF-Connecting-IP", "192.30.252.1")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad HMAC after IP allowed, got %d", w.Code)
	}
}

func TestWebhookEmptyCIDRsSkipsIPCheck(t *testing.T) {
	srv := New(testSecret, newTestConfig(), nil, nil, &testPool{}, hostedload.NewTracker(), nil)
	body := webhookBody("in_progress", "owner/repo", []string{"self-hosted"}, 42)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-Hub-Signature-256", signBody(body))
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
}

func TestHealthz(t *testing.T) {
	srv := New(testSecret, newTestConfig(), nil, nil, &testPool{}, hostedload.NewTracker(), nil)
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

type cancelCall struct {
	repo    string
	headSHA string
}

type fakeRunCanceller struct {
	mu        sync.Mutex
	calls     []cancelCall
	cancelled int
	err       error
	// called is signalled once per call so a test can wait for the handler's
	// background cancellation goroutine, since the webhook acks before it runs.
	called chan struct{}
}

func (f *fakeRunCanceller) CancelActiveRunsForHeadSHA(
	_ context.Context,
	repo string,
	headSHA string,
) (int, error) {
	f.mu.Lock()
	f.calls = append(f.calls, cancelCall{repo: repo, headSHA: headSHA})
	cancelled := f.cancelled
	err := f.err
	signal := f.called
	f.mu.Unlock()
	if signal != nil {
		select {
		case signal <- struct{}{}:
		default:
		}
	}

	if err != nil {
		return 0, err
	}

	return cancelled, nil
}

func (f *fakeRunCanceller) Calls() []cancelCall {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]cancelCall(nil), f.calls...)
}

// waitCalled blocks until the background cancellation goroutine has invoked the
// canceller, or fails the test after a short timeout.
func (f *fakeRunCanceller) waitCalled(t *testing.T) {
	t.Helper()
	select {
	case <-f.called:
	case <-time.After(2 * time.Second):
		t.Fatal("run canceller was not called within 2s")
	}
}

func pullRequestBody(action string, repo string, headSHA string, number int) []byte {
	payload := webhookPayload{
		Action:     webhookAction(action),
		Repository: webhookRepo{FullName: repo},
	}
	payload.PullRequest.Number = number
	payload.PullRequest.Head.SHA = headSHA
	body, _ := json.Marshal(payload)

	return body
}

func postPullRequestWebhook(t *testing.T, srv *Server, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-Hub-Signature-256", signBody(body))
	req.Header.Set("X-Github-Event", "pull_request")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	return w
}

func TestPullRequestClosedCancelsRunsForHeadSHA(t *testing.T) {
	rc := &fakeRunCanceller{cancelled: 2, called: make(chan struct{}, 1)}
	srv := New(
		testSecret,
		newTestConfig(),
		nil,
		nil,
		&testPool{},
		hostedload.NewTracker(),
		nil,
		WithRunCanceller(rc),
	)
	w := postPullRequestWebhook(t, srv, pullRequestBody("closed", "agoodkind/lmd", "abc123", 42))
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNoContent)
	}

	rc.waitCalled(t)
	calls := rc.Calls()
	if len(calls) != 1 {
		t.Fatalf("cancel calls = %d, want 1", len(calls))
	}

	if calls[0].repo != "agoodkind/lmd" || calls[0].headSHA != "abc123" {
		t.Fatalf("cancel call = %+v, want repo agoodkind/lmd head abc123", calls[0])
	}
}

func TestPullRequestNonClosedActionDoesNotCancel(t *testing.T) {
	rc := &fakeRunCanceller{}
	srv := New(
		testSecret,
		newTestConfig(),
		nil,
		nil,
		&testPool{},
		hostedload.NewTracker(),
		nil,
		WithRunCanceller(rc),
	)
	w := postPullRequestWebhook(t, srv, pullRequestBody("opened", "agoodkind/lmd", "abc123", 42))
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNoContent)
	}

	if got := len(rc.Calls()); got != 0 {
		t.Fatalf("cancel calls = %d, want 0 for a non-closed action", got)
	}
}

func TestPullRequestClosedWithoutHeadSHADoesNotCancel(t *testing.T) {
	rc := &fakeRunCanceller{}
	srv := New(
		testSecret,
		newTestConfig(),
		nil,
		nil,
		&testPool{},
		hostedload.NewTracker(),
		nil,
		WithRunCanceller(rc),
	)
	w := postPullRequestWebhook(t, srv, pullRequestBody("closed", "agoodkind/lmd", "", 42))
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNoContent)
	}

	if got := len(rc.Calls()); got != 0 {
		t.Fatalf("cancel calls = %d, want 0 when head sha is missing", got)
	}
}

func TestPullRequestClosedWithoutCancellerReturns204(t *testing.T) {
	srv := New(testSecret, newTestConfig(), nil, nil, &testPool{}, hostedload.NewTracker(), nil)
	w := postPullRequestWebhook(t, srv, pullRequestBody("closed", "agoodkind/lmd", "abc123", 42))
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNoContent)
	}
}

func TestPullRequestClosedCancellerErrorStillReturns204(t *testing.T) {
	rc := &fakeRunCanceller{err: errors.New("github unavailable"), called: make(chan struct{}, 1)}
	srv := New(
		testSecret,
		newTestConfig(),
		nil,
		nil,
		&testPool{},
		hostedload.NewTracker(),
		nil,
		WithRunCanceller(rc),
	)
	w := postPullRequestWebhook(t, srv, pullRequestBody("closed", "agoodkind/lmd", "abc123", 42))
	if w.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d (cancellation is best-effort)", w.Code, http.StatusNoContent)
	}

	rc.waitCalled(t)
	if got := len(rc.Calls()); got != 1 {
		t.Fatalf("cancel calls = %d, want 1", got)
	}
}

func TestWorkflowJobWebhookIgnoresPullRequestPath(t *testing.T) {
	rc := &fakeRunCanceller{}
	pool := &testPool{}
	srv := New(
		testSecret,
		newTestConfig(),
		nil,
		nil,
		pool,
		hostedload.NewTracker(),
		nil,
		WithRunCanceller(rc),
	)
	// A workflow_job delivery carries no X-Github-Event: pull_request header, so it
	// keeps the existing action switch and never calls the run canceller.
	w := postWebhook(
		t,
		srv,
		webhookBody("queued", "owner/repo", []string{"self-hosted", "macOS"}, 42),
	)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusAccepted)
	}

	if got := len(rc.Calls()); got != 0 {
		t.Fatalf("cancel calls = %d, want 0 for a workflow_job delivery", got)
	}
}

func TestWithCASMountsServicePrefixesBehindBearerAuth(t *testing.T) {
	var calledPaths []string
	stubCAS := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calledPaths = append(calledPaths, r.URL.Path)
		w.WriteHeader(http.StatusOK)
	})

	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{},
		hostedload.NewTracker(),
		nil,
		WithCAS(stubCAS),
	)

	for _, prefix := range cas.ServicePrefixes() {
		target := prefix + "ProbeMethod"

		unauthReq := httptest.NewRequest(http.MethodPost, target, nil)
		unauthRec := httptest.NewRecorder()
		srv.ServeHTTP(unauthRec, unauthReq)
		if unauthRec.Code != http.StatusUnauthorized {
			t.Fatalf("POST %s without token = %d, want 401", target, unauthRec.Code)
		}

		wrongReq := httptest.NewRequest(http.MethodPost, target, nil)
		wrongReq.Header.Set("Authorization", "Bearer wrong-token")
		wrongRec := httptest.NewRecorder()
		srv.ServeHTTP(wrongRec, wrongReq)
		if wrongRec.Code != http.StatusUnauthorized {
			t.Fatalf("POST %s with wrong token = %d, want 401", target, wrongRec.Code)
		}

		authReq := httptest.NewRequest(http.MethodPost, target, nil)
		authReq.Header.Set("Authorization", "Bearer "+string(testCapacityToken))
		authRec := httptest.NewRecorder()
		srv.ServeHTTP(authRec, authReq)
		if authRec.Code != http.StatusOK {
			t.Fatalf("POST %s with valid token = %d, want 200", target, authRec.Code)
		}
	}

	if len(calledPaths) != len(cas.ServicePrefixes()) {
		t.Fatalf("called paths = %v, want %d calls", calledPaths, len(cas.ServicePrefixes()))
	}
}

func TestRequireBearer(t *testing.T) {
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		&testPool{},
		hostedload.NewTracker(),
		nil,
	)

	calls := 0
	protected := srv.RequireBearer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls++
			w.WriteHeader(http.StatusNoContent)
		}),
	)

	testCases := []struct {
		name       string
		authHeader string
		wantStatus int
		wantCall   bool
	}{
		{
			name:       "missing header",
			authHeader: "",
			wantStatus: http.StatusUnauthorized,
			wantCall:   false,
		},
		{
			name:       "non-bearer scheme",
			authHeader: "Basic dXNlcjpwYXNz",
			wantStatus: http.StatusUnauthorized,
			wantCall:   false,
		},
		{
			name:       "wrong token",
			authHeader: "Bearer wrong-token",
			wantStatus: http.StatusUnauthorized,
			wantCall:   false,
		},
		{
			name:       "valid token",
			authHeader: "Bearer " + string(testCapacityToken),
			wantStatus: http.StatusNoContent,
			wantCall:   true,
		},
		{
			name:       "case-insensitive bearer prefix",
			authHeader: "bearer " + string(testCapacityToken),
			wantStatus: http.StatusNoContent,
			wantCall:   true,
		},
	}

	for _, testCase := range testCases {
		t.Run(
			testCase.name,
			func(t *testing.T) {
				before := calls
				req := httptest.NewRequest(http.MethodPost, "/cas", nil)
				if testCase.authHeader != "" {
					req.Header.Set("Authorization", testCase.authHeader)
				}

				rec := httptest.NewRecorder()
				protected.ServeHTTP(rec, req)
				if rec.Code != testCase.wantStatus {
					t.Fatalf("status = %d, want %d", rec.Code, testCase.wantStatus)
				}

				gotCall := calls > before
				if gotCall != testCase.wantCall {
					t.Fatalf("handler called = %v, want %v", gotCall, testCase.wantCall)
				}
			},
		)
	}

	// Token rotation via Reconfigure immediately applies to RequireBearer.
	rotatedToken := []byte("rotated-capacity-token")
	srv.Reconfigure(testSecret, newTestConfig(), rotatedToken, nil)

	oldReq := httptest.NewRequest(http.MethodPost, "/cas", nil)
	oldReq.Header.Set("Authorization", "Bearer "+string(testCapacityToken))
	oldRec := httptest.NewRecorder()
	protected.ServeHTTP(oldRec, oldReq)
	if oldRec.Code != http.StatusUnauthorized {
		t.Fatalf("old token after reconfigure = %d, want 401", oldRec.Code)
	}

	newReq := httptest.NewRequest(http.MethodPost, "/cas", nil)
	newReq.Header.Set("Authorization", "Bearer "+string(rotatedToken))
	newRec := httptest.NewRecorder()
	protected.ServeHTTP(newRec, newReq)
	if newRec.Code != http.StatusNoContent {
		t.Fatalf("rotated token after reconfigure = %d, want 204", newRec.Code)
	}

	// Empty token fails closed.
	srv.Reconfigure(testSecret, newTestConfig(), nil, nil)
	closedReq := httptest.NewRequest(http.MethodPost, "/cas", nil)
	closedReq.Header.Set("Authorization", "Bearer "+string(rotatedToken))
	closedRec := httptest.NewRecorder()
	protected.ServeHTTP(closedRec, closedReq)
	if closedRec.Code != http.StatusUnauthorized {
		t.Fatalf("empty configured token = %d, want 401", closedRec.Code)
	}
}

func TestCapacityReportsHealthyAndWarmingCounts(t *testing.T) {
	pool := &testPool{
		ready: false,
		snapshot: runnerpool.Snapshot{
			RunnerCount: 2,
			Idle:        0,
			Busy:        0,
			Warming:     2,
			Healthy:     false,
		},
	}
	srv := New(
		testSecret,
		newTestConfig(),
		testCapacityToken,
		nil,
		pool,
		hostedload.NewTracker(),
		nil,
	)
	resp := capacityRequest(t, srv, "/capacity?repo=owner/repo")
	if resp.Available {
		t.Fatal("available = true, want false")
	}

	if resp.Healthy {
		t.Fatal("healthy = true, want false")
	}

	if resp.Warming != 2 {
		t.Fatalf("warming = %d, want 2", resp.Warming)
	}
}
