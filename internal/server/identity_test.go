package server

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"goodkind.io/gha-mac-broker/internal/cas"
	"goodkind.io/gha-mac-broker/internal/config"
)

func TestSeparateCacheCredentials(t *testing.T) {
	t.Parallel()
	cfg := new(config.Config)
	cfg.CAS.Dir = t.TempDir()
	cfg.CAS.ClientTokens = make(map[string]string)

	for _, name := range []string{"mac", "github"} {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte("test-"+name), 0o600); err != nil {
			t.Fatal(err)
		}

		cfg.CAS.ClientTokens[name] = path
	}

	srv := New(nil, cfg, testCapacityToken, nil, nil, nil, nil)

	for _, name := range []string{"mac", "github"} {
		req := httptest.NewRequest(
			http.MethodPost,
			cas.ReportPath,
			strings.NewReader(`{"compiler_misses":1}`),
		)
		req.Header.Set("Authorization", "Bearer test-"+name)
		req.Header.Set(cas.ClientHeader, "forged")
		req.Header.Set("X-Cas-Repository", "Owner/Repo")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("report: %d", rec.Code)
		}

		req = httptest.NewRequest(http.MethodGet, metricsPath, nil)
		req.Header.Set("Authorization", "Bearer test-"+name)
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatal("client read operator metrics")
		}
	}

	clients := readMetrics(t, srv).Clients
	if len(clients) != 2 || clients[0].Client == clients[1].Client {
		t.Fatalf("clients: %+v", clients)
	}

	for _, client := range clients {
		if client.Repository != "owner/repo" || client.CompilerMisses != 1 ||
			(client.Client != "mac" && client.Client != "github") {
			t.Fatalf("incorrect client: %+v", client)
		}
	}
}
