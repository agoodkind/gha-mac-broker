package webhookcidrs

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// DefaultRefreshInterval is how often the daemon refreshes GitHub's webhook
// source CIDRs from the /meta API.
const DefaultRefreshInterval = 6 * time.Hour

// Setter receives updated webhook CIDR allowlists during background refreshes.
type Setter interface {
	SetWebhookCIDRs(cidrs []*net.IPNet)
}

type panicError struct {
	message string
}

func (e *panicError) Error() string { return e.message }

// RefreshOnce fetches live GitHub webhook CIDRs, updates target, and writes
// cachePath when non-empty.
//
// RefreshOnce calls Fetch against metaURL, applies the parsed allowlist to
// target through SetWebhookCIDRs, and persists the raw list to cachePath when
// cachePath is non-empty. When fetching fails, target keeps its existing
// allowlist unchanged and RefreshOnce returns the fetch error.
//
// Example:
//
//	// On HTTP 200, srv's allowlist updates immediately and cidrs.txt is replaced atomically.
//	// On HTTP 503, srv keeps its previous allowlist and RefreshOnce returns ErrMetaStatus.
//	if err := webhookcidrs.RefreshOnce(ctx, srv, "/etc/broker/cidrs.txt", nil, ""); err != nil {
//		slog.Warn("keeping existing allowlist after refresh failure", "err", err)
//	}
func RefreshOnce(
	ctx context.Context,
	target Setter,
	cachePath string,
	client *http.Client,
	metaURL string,
) error {
	raw, nets, err := Fetch(ctx, client, metaURL)
	if err != nil {
		return err
	}

	target.SetWebhookCIDRs(nets)
	if cachePath != "" {
		if writeErr := WriteCache(cachePath, raw); writeErr != nil {
			slog.WarnContext(
				ctx,
				"write github webhook CIDRs cache failed",
				"err",
				writeErr,
				"path",
				cachePath,
			)
		}
	}

	slog.InfoContext(
		ctx,
		"refreshed github webhook CIDRs",
		"count",
		len(nets),
		"cache_path",
		cachePath,
	)

	return nil
}

// StartRefresh runs a background ticker that refreshes GitHub webhook CIDRs on
// interval until ctx is canceled and returns a channel closed on exit.
//
// On each tick, StartRefresh resolves the current cache path through
// cachePathFunc when provided, fetches live ranges from metaURL, and applies
// them to target. When interval is non-positive, DefaultRefreshInterval is
// used.
//
// Example:
//
//	// Every 6 hours, live /meta ranges replace srv's allowlist and update cidrs.txt.
//	// Canceling ctx stops the ticker and closes done after any in-flight refresh finishes.
//	ctx, cancel := context.WithCancel(context.Background())
//	done := webhookcidrs.StartRefresh(
//		ctx,
//		srv,
//		srv.WebhookCIDRsPath,
//		nil,
//		webhookcidrs.DefaultMetaURL,
//		6*time.Hour,
//	)
//	cancel()
//	<-done
func StartRefresh(
	ctx context.Context,
	target Setter,
	cachePathFunc func() string,
	client *http.Client,
	metaURL string,
	interval time.Duration,
) <-chan struct{} {
	if interval <= 0 {
		interval = DefaultRefreshInterval
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if rec := recover(); rec != nil {
				slog.ErrorContext(
					ctx,
					"webhook CIDRs refresher panic recovered",
					"err",
					&panicError{message: fmt.Sprintf("panic: %v", rec)},
				)
			}
		}()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cachePath := ""
				if cachePathFunc != nil {
					cachePath = cachePathFunc()
				}

				if err := RefreshOnce(ctx, target, cachePath, client, metaURL); err != nil {
					slog.WarnContext(
						ctx,
						"refresh github webhook CIDRs failed; keeping existing list",
						"err",
						err,
					)
				}
			}
		}
	}()

	return done
}
