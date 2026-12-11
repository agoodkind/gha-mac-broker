package webhookcidrs_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"goodkind.io/gha-mac-broker/internal/webhookcidrs"
)

func TestFetchParsesMetaHooks(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("User-Agent") != "gha-mac-broker" {
				t.Errorf("User-Agent = %q, want gha-mac-broker", r.Header.Get("User-Agent"))
			}

			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(
				[]byte(`{"hooks":["9.234.106.48/28","140.82.112.0/20","2a0a:a440::/29"]}`),
			)
		}),
	)
	t.Cleanup(srv.Close)

	raw, nets, err := webhookcidrs.Fetch(context.Background(), srv.Client(), srv.URL)
	if err != nil {
		t.Fatalf("Fetch returned error: %v", err)
	}

	if len(raw) != 3 || len(nets) != 3 {
		t.Fatalf("got %d raw / %d nets, want 3", len(raw), len(nets))
	}

	if raw[0] != "9.234.106.48/28" || nets[0].String() != "9.234.106.48/28" {
		t.Fatalf("first CIDR = %q / %q, want 9.234.106.48/28", raw[0], nets[0].String())
	}
}

func TestFetchRejectsNon200AndEmptyHooks(t *testing.T) {
	t.Parallel()

	t.Run(
		"non-200",
		func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "boom", http.StatusBadGateway)
				}),
			)
			t.Cleanup(srv.Close)

			_, _, err := webhookcidrs.Fetch(context.Background(), srv.Client(), srv.URL)
			if !errors.Is(err, webhookcidrs.ErrMetaStatus) {
				t.Fatalf("err = %v, want ErrMetaStatus", err)
			}
		},
	)

	t.Run(
		"empty-hooks",
		func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte(`{"hooks":[]}`))
				}),
			)
			t.Cleanup(srv.Close)

			_, _, err := webhookcidrs.Fetch(context.Background(), srv.Client(), srv.URL)
			if !errors.Is(err, webhookcidrs.ErrEmptyHooks) {
				t.Fatalf("err = %v, want ErrEmptyHooks", err)
			}
		},
	)

	t.Run(
		"invalid-cidr",
		func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte(`{"hooks":["not-a-cidr"]}`))
				}),
			)
			t.Cleanup(srv.Close)

			_, _, err := webhookcidrs.Fetch(context.Background(), srv.Client(), srv.URL)
			if err == nil {
				t.Fatal("expected error for invalid CIDR")
			}
		},
	)
}

func TestWriteCacheAtomicallyWritesSortedLinesWith0600(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "github-webhook-cidrs.txt")
	entries := []string{"9.234.106.48/28", "140.82.112.0/20"}

	if err := webhookcidrs.WriteCache(path, entries); err != nil {
		t.Fatalf("WriteCache returned error: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}

	want := "9.234.106.48/28\n140.82.112.0/20\n"
	if string(raw) != want {
		t.Fatalf("content = %q, want %q", string(raw), want)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat returned error: %v", err)
	}

	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o, want 0600", info.Mode().Perm())
	}
}
