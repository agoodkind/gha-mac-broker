package ghapp

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWorkflowJobStatus(t *testing.T) {
	t.Parallel()

	pemKey, _ := testKeyPEM(t)

	for _, tc := range []struct {
		name string
		code int
		body string
		want string
	}{
		{"queued", http.StatusOK, `{"id":123,"status":"queued"}`, "queued"},
		{"running", http.StatusOK, `{"id":123,"status":"in_progress"}`, "in_progress"},
		{
			"cancelled",
			http.StatusOK,
			`{"id":123,"status":"completed","conclusion":"cancelled"}`,
			"completed",
		},
		{"API error", http.StatusNotFound, `{"id":123,"status":"completed"}`, ""},
		{"malformed", http.StatusOK, `{"id":123,"status":"completed"`, ""},
		{"wrong job", http.StatusOK, `{"id":999,"status":"completed"}`, ""},
		{"missing status", http.StatusOK, `{"id":123}`, ""},
		{"invalid status", http.StatusOK, `{"id":123,"status":"cancelled"}`, ""},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				t.Parallel()

				transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
					recorder := httptest.NewRecorder()

					switch r.Method + " " + r.URL.Path {
					case "GET /repos/agoodkind/lmd/installation":
						_, _ = recorder.WriteString(`{"id":42}`)
					case "POST /app/installations/42/access_tokens":
						_, _ = recorder.WriteString(`{"token":"test-token"}`)
					case "GET /repos/agoodkind/lmd/actions/jobs/123":
						if r.Header.Get("Authorization") != "token test-token" {
							t.Error("job lookup did not use the installation token")
						}

						recorder.WriteHeader(tc.code)
						_, _ = recorder.WriteString(tc.body)
					default:
						t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
					}

					return recorder.Result(), nil
				})

				client, err := New(
					"12345",
					pemKey,
					WithHTTPClient(&http.Client{Transport: transport}),
				)
				if err != nil {
					t.Fatal(err)
				}

				got, err := client.WorkflowJobStatus(t.Context(), "agoodkind/lmd", 123)
				if got != tc.want || (err != nil) != (tc.want == "") {
					t.Fatalf("WorkflowJobStatus() = %q, %v, want status %q", got, err, tc.want)
				}
			},
		)
	}
}
