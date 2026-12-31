package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"goodkind.io/gha-mac-broker/internal/hostedload"
	"goodkind.io/gha-mac-broker/internal/runnerpool"
)

type fakeClock struct {
	now time.Time
}

func (f *fakeClock) Now() time.Time {
	return f.now
}

func (f *fakeClock) Advance(d time.Duration) {
	f.now = f.now.Add(d)
}

func capacityRequestWithToken(
	t *testing.T,
	srv *Server,
	target string,
	token string,
) capacityResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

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

func sendSignedWebhook(t *testing.T, srv *Server, body string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(body))
	req.Header.Set("X-Hub-Signature-256", signBody([]byte(body)))
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	return w.Code
}

func TestCapacityReservesIdleSlotsAndBlocksOversubscription(t *testing.T) {
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			Idle:    2,
			Queued:  0,
			Healthy: true,
			Ready:   true,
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
	clk := &fakeClock{now: time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)}
	srv.now = clk

	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-a&run_id=101").Available {
		t.Fatal("first run should reserve slot 1")
	}

	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-b&run_id=102").Available {
		t.Fatal("second run should reserve slot 2")
	}

	// Third concurrent run must see available=false instead of oversubscribing.
	if capacityRequest(t, srv, "/capacity?repo=owner/repo-c&run_id=103").Available {
		t.Fatal("third run should not observe available capacity while both slots are reserved")
	}

	// Idempotent retry by an existing reservation holder still succeeds.
	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-a&run_id=101").Available {
		t.Fatal("existing reservation holder should still observe available=true on retry")
	}
}

func TestOnlyGrantedAuthenticatedReservationsPrepareRunners(t *testing.T) {
	pool := &testPool{ready: true, snapshot: runnerpool.Snapshot{Idle: 1, Ready: true}}
	var calls []slotReservationKey
	pool.prepare = func(repo string, runID int64, expires time.Time) {
		calls = append(calls, slotReservationKey{repo: repo, runID: runID})
		if !expires.Equal(time.Unix(0, 0).Add(slotReservationTTL)) {
			t.Errorf("unexpected deadline %v", expires)
		}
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
	srv.now = &fakeClock{now: time.Unix(0, 0)}
	const target = "/capacity?repo=owner/repo&run_id=42"
	capacityRequestWithToken(t, srv, target, "")
	capacityRequestWithToken(t, srv, target, "invalid")
	capacityRequest(t, srv, "/capacity?repo=owner/repo")
	capacityRequest(t, srv, "/capacity?run_id=42")
	if len(calls) != 0 {
		t.Fatalf("unexpected preparations %v", calls)
	}

	capacityRequest(t, srv, target)
	capacityRequest(t, srv, "/capacity?repo=owner/other&run_id=43")
	if len(calls) != 1 || calls[0] != (slotReservationKey{repo: "owner/repo", runID: 42}) {
		t.Fatalf("unexpected preparations %v", calls)
	}
}

func TestCapacityReservationReleasedOnMatchingQueuedWebhookOnly(t *testing.T) {
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			Idle:    1,
			Queued:  0,
			Healthy: true,
			Ready:   true,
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
	clk := &fakeClock{now: time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)}
	srv.now = clk

	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-a&run_id=201").Available {
		t.Fatal("first run should reserve the single idle slot")
	}

	// The route job completing on ubuntu-latest shares run_id 201 and must not
	// release the reservation before the macOS pool job is queued.
	routeCompleted := `{"action":"completed","repository":{"full_name":"owner/repo-a"},` +
		`"workflow_job":{"id":500,"run_id":201,"labels":["ubuntu-latest"],"conclusion":"success"}}`
	if code := sendSignedWebhook(t, srv, routeCompleted); code != http.StatusNoContent {
		t.Fatalf("non-pool completed webhook status = %d, want 204", code)
	}

	if capacityRequest(t, srv, "/capacity?repo=owner/repo-b&run_id=202").Available {
		t.Fatal("non-pool job completion must not release the macOS slot reservation")
	}

	// Queuing the matching self-hosted job releases the reservation.
	poolQueued := `{"action":"queued","repository":{"full_name":"owner/repo-a"},` +
		`"workflow_job":{"id":501,"run_id":201,"labels":["self-hosted","macos-26"]}}`
	if code := sendSignedWebhook(t, srv, poolQueued); code != http.StatusAccepted {
		t.Fatalf("pool queued webhook status = %d, want 202", code)
	}

	// Once the pool reports another idle slot, run 202 can claim it immediately.
	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-b&run_id=202").Available {
		t.Fatal("reservation should be released after matching queued webhook")
	}
}

func TestCapacityReservationExpiresAfterTTL(t *testing.T) {
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			Idle:    1,
			Queued:  0,
			Healthy: true,
			Ready:   true,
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
	clk := &fakeClock{now: time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)}
	srv.now = clk

	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-a&run_id=301").Available {
		t.Fatal("first run should reserve the idle slot")
	}

	clk.Advance(slotReservationTTL - time.Second)
	if capacityRequest(t, srv, "/capacity?repo=owner/repo-b&run_id=302").Available {
		t.Fatal("reservation should still be active before TTL elapses")
	}

	clk.Advance(time.Second)
	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-b&run_id=302").Available {
		t.Fatal("expired reservation should free the slot for the next run")
	}
}

func TestCapacityUnauthenticatedDoesNotReserve(t *testing.T) {
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			Idle:    1,
			Queued:  0,
			Healthy: true,
			Ready:   true,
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

	if !capacityRequestWithToken(t, srv, "/capacity?repo=owner/repo-a&run_id=401", "").Available {
		t.Fatal("unauthenticated probe should read available=true when slot is idle")
	}

	if !capacityRequestWithToken(
		t,
		srv,
		"/capacity?repo=owner/repo-b&run_id=402",
		"wrong-token",
	).Available {
		t.Fatal(
			"wrong-token probe should still read available=true because prior probe did not reserve",
		)
	}

	// An authenticated probe reserves the slot, and a subsequent unauthenticated
	// probe sees available=false.
	if !capacityRequest(t, srv, "/capacity?repo=owner/repo-c&run_id=403").Available {
		t.Fatal("authenticated probe should reserve the idle slot")
	}

	if capacityRequestWithToken(t, srv, "/capacity?repo=owner/repo-d&run_id=404", "").Available {
		t.Fatal("unauthenticated probe should observe available=false while slot is reserved")
	}
}

func TestCapacityAcceptsCASTokenForReservation(t *testing.T) {
	pool := &testPool{
		ready: true,
		snapshot: runnerpool.Snapshot{
			Idle:    1,
			Queued:  0,
			Healthy: true,
			Ready:   true,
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
	srv.casTokens = map[string][]byte{"ci": []byte("test-cas-token")}

	if !capacityRequestWithToken(
		t,
		srv,
		"/capacity?repo=owner/repo-a&run_id=501",
		"test-cas-token",
	).Available {
		t.Fatal("valid CAS token should acquire a slot reservation")
	}

	if capacityRequest(t, srv, "/capacity?repo=owner/repo-b&run_id=502").Available {
		t.Fatal("second run should be blocked by the CAS-authenticated reservation")
	}
}
