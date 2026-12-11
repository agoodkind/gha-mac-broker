package ghapp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestListQueuedPoolJobsFiltersQueuedAndLabels(t *testing.T) {
	t.Parallel()

	pemKey, _ := testKeyPEM(t)
	created := time.Date(2026, 12, 10, 7, 44, 28, 0, time.UTC)

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/repos/agoodkind/lmd/installation":
				_, _ = w.Write([]byte(`{"id":42}`))
			case "/app/installations/42/access_tokens":
				_, _ = w.Write([]byte(`{"token":"inst-tok","expires_at":"2099-01-01T00:00:00Z"}`))
			case "/repos/agoodkind/lmd/actions/runs":
				if r.URL.Query().Get("status") == "queued" {
					_, _ = w.Write([]byte(`{"total_count":1,"workflow_runs":[{"id":101}]}`))

					return
				}

				_, _ = w.Write([]byte(`{"total_count":2,"workflow_runs":[{"id":101},{"id":102}]}`))
			case "/repos/agoodkind/lmd/actions/runs/101/jobs":
				_, _ = w.Write(
					[]byte(
						`{"total_count":2,"jobs":[
				{"id":1001,"status":"queued","labels":["ubuntu-latest"],"created_at":"2026-12-10T07:44:28Z"},
				{"id":1002,"status":"queued","labels":["agk-local-macos-26"],"created_at":"2026-12-10T07:44:28Z"}
			]}`,
					),
				)
			case "/repos/agoodkind/lmd/actions/runs/102/jobs":
				_, _ = w.Write(
					[]byte(
						`{"total_count":1,"jobs":[
				{"id":1003,"status":"in_progress","labels":["agk-local-macos-26"],"created_at":"2026-12-10T07:44:28Z"}
			]}`,
					),
				)
			default:
				http.NotFound(w, r)
			}
		}),
	)
	t.Cleanup(srv.Close)

	client, err := New("12345", pemKey, WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	client.apiBase = srv.URL

	jobs, err := client.ListQueuedPoolJobs(
		context.Background(),
		[]string{"agoodkind/lmd"},
		[]string{"AGK-LOCAL-MACOS-26"},
	)
	if err != nil {
		t.Fatalf("ListQueuedPoolJobs() error = %v", err)
	}

	if len(jobs) != 1 {
		t.Fatalf("got %d jobs, want 1: %+v", len(jobs), jobs)
	}

	if jobs[0].JobID != 1002 || jobs[0].RunID != 101 || jobs[0].Repo != "agoodkind/lmd" ||
		!jobs[0].CreatedAt.Equal(created) {
		t.Fatalf("unexpected job: %+v", jobs[0])
	}
}
