// Package webhookcidrs fetches, parses, and caches GitHub's webhook source
// CIDR ranges from the GitHub /meta API so the broker does not rely on a
// static file.
package webhookcidrs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultMetaURL is GitHub's public metadata endpoint advertising .hooks[].
	DefaultMetaURL = "https://api.github.com/meta"

	// DefaultTimeout bounds one HTTP request to the GitHub /meta endpoint.
	DefaultTimeout = 15 * time.Second

	// maxMetaBodyBytes bounds how much of the /meta response body is decoded.
	maxMetaBodyBytes = 1 << 20

	// cacheFileMode matches the private permissions used for broker data files.
	cacheFileMode os.FileMode = 0o600
)

var (
	// ErrEmptyHooks reports that a CIDR source contained no valid entries.
	ErrEmptyHooks = errors.New("webhookcidrs: no hook CIDRs found")

	// ErrMetaStatus reports a non-200 HTTP status from the GitHub /meta API.
	ErrMetaStatus = errors.New("webhookcidrs: unexpected meta status")
)

type metaResponse struct {
	Hooks []string `json:"hooks"`
}

// Fetch retrieves and parses GitHub's webhook CIDR ranges from metaURL.
//
// Fetch performs a GET request against GitHub's metadata endpoint, decodes the
// .hooks[] CIDR array, and parses every entry into [net.IPNet] values. When
// client is nil, Fetch uses a default HTTP client with DefaultTimeout. When
// metaURL is empty, Fetch uses DefaultMetaURL.
//
// Example:
//
//	// GitHub /meta returns {"hooks": ["9.234.106.48/28", "140.82.112.0/20"]}.
//	raw, nets, err := webhookcidrs.Fetch(ctx, nil, webhookcidrs.DefaultMetaURL)
//	if err != nil {
//		return err
//	}
//	// raw[0] == "9.234.106.48/28"
//	// nets[0].Contains(net.ParseIP("9.234.106.50")) == true
func Fetch(
	ctx context.Context,
	client *http.Client,
	metaURL string,
) ([]string, []*net.IPNet, error) {
	if client == nil {
		client = &http.Client{Timeout: DefaultTimeout}
	}

	if metaURL == "" {
		metaURL = DefaultMetaURL
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
	if err != nil {
		slog.ErrorContext(ctx, "build github meta request failed", "err", err, "url", metaURL)

		return nil, nil, fmt.Errorf("webhookcidrs: build meta request: %w", err)
	}

	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "gha-mac-broker")

	resp, err := client.Do(req)
	if err != nil {
		slog.WarnContext(ctx, "fetch github meta failed", "err", err, "url", metaURL)

		return nil, nil, fmt.Errorf("webhookcidrs: fetch meta: %w", err)
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		slog.WarnContext(
			ctx,
			"github meta status not ok",
			"status",
			resp.StatusCode,
			"url",
			metaURL,
		)

		return nil, nil, fmt.Errorf("%w: %d", ErrMetaStatus, resp.StatusCode)
	}

	var meta metaResponse
	decoder := json.NewDecoder(io.LimitReader(resp.Body, maxMetaBodyBytes))
	if err := decoder.Decode(&meta); err != nil {
		slog.WarnContext(ctx, "decode github meta failed", "err", err, "url", metaURL)

		return nil, nil, fmt.Errorf("webhookcidrs: decode meta: %w", err)
	}

	raw, nets, err := Parse(meta.Hooks)
	if err != nil {
		return nil, nil, err
	}

	return raw, nets, nil
}

// Parse trims, validates, and converts CIDR strings into [net.IPNet] values.
//
// Blank lines and lines beginning with '#' are skipped so Parse accepts both
// JSON arrays from /meta and cached newline-delimited files. Parse returns
// ErrEmptyHooks when no valid CIDR entry remains after filtering.
//
// Example:
//
//	raw, nets, err := webhookcidrs.Parse([]string{
//		"# GitHub hook ranges",
//		"",
//		" 140.82.112.0/20 ",
//	})
//	if err != nil {
//		return err
//	}
//	// raw == []string{"140.82.112.0/20"}
//	// nets[0].Contains(net.ParseIP("140.82.115.10")) == true
func Parse(entries []string) ([]string, []*net.IPNet, error) {
	raw := make([]string, 0, len(entries))
	nets := make([]*net.IPNet, 0, len(entries))

	for _, entry := range entries {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}

		_, ipNet, err := net.ParseCIDR(trimmed)
		if err != nil {
			slog.Warn("parse github webhook CIDR failed", "err", err, "cidr", trimmed)

			return nil, nil, fmt.Errorf("webhookcidrs: parse CIDR %q: %w", trimmed, err)
		}

		raw = append(raw, trimmed)
		nets = append(nets, ipNet)
	}

	if len(nets) == 0 {
		return nil, nil, ErrEmptyHooks
	}

	return raw, nets, nil
}

// WriteCache atomically writes raw CIDR strings to path, one entry per line.
//
// WriteCache creates a temporary file in the target directory, writes all
// entries, sets mode 0600, and renames the temporary file over path so a
// concurrent reader never sees a truncated file. When path is empty,
// WriteCache returns nil without writing anything.
//
// Example:
//
//	err := webhookcidrs.WriteCache("/var/lib/broker/cidrs.txt", []string{
//		"9.234.106.48/28",
//		"140.82.112.0/20",
//	})
//	if err != nil {
//		return err
//	}
//	// /var/lib/broker/cidrs.txt (mode 0600) now contains:
//	// 9.234.106.48/28
//	// 140.82.112.0/20
func WriteCache(path string, raw []string) error {
	if path == "" {
		return nil
	}

	dir := filepath.Dir(path)
	tmpFile, err := os.CreateTemp(dir, ".github-webhook-cidrs-*")
	if err != nil {
		slog.Warn("create webhook CIDRs temp cache failed", "err", err, "dir", dir)

		return fmt.Errorf("webhookcidrs: create temp cache in %s: %w", dir, err)
	}

	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	content := strings.Join(raw, "\n") + "\n"
	if _, err := tmpFile.WriteString(content); err != nil {
		_ = tmpFile.Close()
		slog.Warn("write webhook CIDRs temp cache failed", "err", err, "path", tmpPath)

		return fmt.Errorf("webhookcidrs: write temp cache %s: %w", tmpPath, err)
	}

	if err := tmpFile.Chmod(cacheFileMode); err != nil {
		_ = tmpFile.Close()
		slog.Warn("chmod webhook CIDRs temp cache failed", "err", err, "path", tmpPath)

		return fmt.Errorf("webhookcidrs: chmod temp cache %s: %w", tmpPath, err)
	}

	if err := tmpFile.Close(); err != nil {
		slog.Warn("close webhook CIDRs temp cache failed", "err", err, "path", tmpPath)

		return fmt.Errorf("webhookcidrs: close temp cache %s: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		slog.Warn("rename webhook CIDRs cache failed", "err", err, "path", path)

		return fmt.Errorf("webhookcidrs: rename cache to %s: %w", path, err)
	}

	cleanup = false
	slog.Debug("wrote webhook CIDRs cache", "path", path, "count", len(raw))

	return nil
}
