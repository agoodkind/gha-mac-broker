package ghapp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
)

func TestCancelClosedPullRequestRunsCancelsOnlyRunsStartedBeforeClose(t *testing.T) {
	t.Parallel()

	pemKey, _ := testKeyPEM(t)
	responses := map[string]string{
		"GET /app/installations":                   `[{"id":42}]`,
		"GET /repos/agoodkind/lmd/installation":    `{"id":42}`,
		"POST /app/installations/42/access_tokens": `{"token":"t","expires_at":"2099-01-01T00:00:00Z"}`,
		"GET /installation/repositories": `{"total_count":1,
			"repositories":[{"full_name":"agoodkind/lmd"}]}`,
		"GET /repos/agoodkind/lmd/actions/runs": `{"total_count":5,"workflow_runs":[
			{"id":1,"event":"pull_request","head_sha":"merged","run_started_at":"2026-12-26T06:18:45Z"},
			{"id":2,"event":"pull_request","head_sha":"merged","run_started_at":"2026-12-26T06:21:31Z"},
			{"id":3,"event":"push","head_sha":"merged","run_started_at":"2026-12-26T06:18:45Z"},
			{"id":4,"event":"pull_request","head_sha":"open","run_started_at":"2026-12-26T06:18:45Z"},
			{"id":5,"event":"pull_request","head_sha":"unlisted","run_started_at":"2026-12-26T06:18:45Z"}
		]}`,
		"GET /repos/agoodkind/lmd/commits/merged/pulls": `[
			{"closed_at":"2026-12-26T06:21:30Z","head":{"sha":"merged"}}]`,
		"GET /repos/agoodkind/lmd/commits/open/pulls": `[
			{"closed_at":"2026-12-26T06:21:30Z","head":{"sha":"open"}},
			{"closed_at":null,"head":{"sha":"open"}}]`,
		"GET /repos/agoodkind/lmd/commits/unlisted/pulls": `[]`,
	}

	var mu sync.Mutex
	var cancels []string
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path != "/app/installations/42/access_tokens" {
				mu.Lock()
				defer mu.Unlock()
				cancels = append(cancels, r.URL.Path)
				w.WriteHeader(http.StatusAccepted)

				return
			}

			body, ok := responses[r.Method+" "+r.URL.Path]
			if !ok || (r.URL.Path == "/app/installations" && r.URL.Query().Get("page") == "2") {
				_, _ = w.Write([]byte(`[]`))

				return
			}

			_, _ = w.Write([]byte(body))
		}),
	)
	t.Cleanup(srv.Close)

	client, err := New("12345", pemKey, WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	client.apiBase = srv.URL

	cancelled, err := client.CancelClosedPullRequestRuns(context.Background())
	if err != nil {
		t.Fatalf("CancelClosedPullRequestRuns() error = %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{"/repos/agoodkind/lmd/actions/runs/1/cancel"}
	if cancelled != 1 || !slices.Equal(cancels, want) {
		t.Fatalf("cancelled = %d, requests = %v, want 1 and %v", cancelled, cancels, want)
	}
}
