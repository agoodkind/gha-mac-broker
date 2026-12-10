package webhookcidrs_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"goodkind.io/gha-mac-broker/internal/webhookcidrs"
)

type stubSetter struct {
	mu    sync.Mutex
	cidrs []*net.IPNet
	calls int
}

func (s *stubSetter) SetWebhookCIDRs(cidrs []*net.IPNet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cidrs = append([]*net.IPNet(nil), cidrs...)
	s.calls++
}

func (s *stubSetter) snapshot() ([]*net.IPNet, int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]*net.IPNet(nil), s.cidrs...), s.calls
}

func TestRefreshOnceUpdatesTargetAndCache(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"hooks":["9.234.98.160/28","140.82.112.0/20"]}`))
		}),
	)
	defer srv.Close()

	target := &stubSetter{}
	cachePath := filepath.Join(t.TempDir(), "cidrs.txt")
	if err := webhookcidrs.RefreshOnce(
		context.Background(),
		target,
		cachePath,
		srv.Client(),
		srv.URL,
	); err != nil {
		t.Fatalf("RefreshOnce() error = %v", err)
	}

	cidrs, calls := target.snapshot()
	if calls != 1 || len(cidrs) != 2 || cidrs[0].String() != "9.234.98.160/28" {
		t.Fatalf("target = (%v, %d), want 2 CIDRs and 1 call", cidrs, calls)
	}

	raw, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("read cache file: %v", err)
	}

	want := "9.234.98.160/28\n140.82.112.0/20\n"
	if string(raw) != want {
		t.Fatalf("cache file = %q, want %q", string(raw), want)
	}
}

func TestRefreshOnceKeepsExistingListOnFetchFailure(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}),
	)
	defer srv.Close()

	_, existing, _ := net.ParseCIDR("192.30.252.0/22")
	target := &stubSetter{cidrs: []*net.IPNet{existing}}
	if err := webhookcidrs.RefreshOnce(
		context.Background(),
		target,
		"",
		srv.Client(),
		srv.URL,
	); err == nil {
		t.Fatal("RefreshOnce() = nil, want error")
	}

	cidrs, calls := target.snapshot()
	if calls != 0 || len(cidrs) != 1 || cidrs[0].String() != "192.30.252.0/22" {
		t.Fatalf("target mutated on failure: (%v, %d)", cidrs, calls)
	}
}

func TestStartRefreshPeriodicallyUpdatesTarget(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"hooks":["9.234.98.176/28"]}`))
		}),
	)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	target := &stubSetter{}
	done := webhookcidrs.StartRefresh(
		ctx,
		target,
		func() string { return "" },
		srv.Client(),
		srv.URL,
		15*time.Millisecond,
	)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cidrs, calls := target.snapshot()
		if calls > 0 && len(cidrs) == 1 && cidrs[0].String() == "9.234.98.176/28" {
			cancel()
			<-done

			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("StartRefresh did not update target before deadline")
}
