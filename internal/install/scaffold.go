package install

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"goodkind.io/gha-mac-broker/internal/webhookcidrs"
)

// exampleConfig is the committed config template scaffolded on first install.
//
//go:embed config.example.toml
var exampleConfig string

const (
	// configDirMode is the private mode for the config directory.
	configDirMode = 0o700
	// configFileMode is the mode for the scaffolded config.toml.
	configFileMode = 0o600
	// secretFileMode is the mode for generated secret files.
	secretFileMode = 0o600
	// secretBytes is the number of random bytes per generated secret.
	secretBytes = 32
	// placeholderHome is the literal home prefix in the example config.
	placeholderHome = "/Users/you"
)

// ensureConfigDir creates the config directory at mode 0700 when absent. An
// existing directory is left untouched so the step is idempotent.
func ensureConfigDir(ctx context.Context, dir string) error {
	if info, err := os.Stat(dir); err == nil && info.IsDir() {
		return nil
	}

	if err := os.MkdirAll(dir, configDirMode); err != nil {
		slog.ErrorContext(ctx, "create config dir failed", "err", err, "dir", dir)
		return fmt.Errorf("install: create config dir %s: %w", dir, err)
	}

	slog.InfoContext(ctx, "created config dir", "dir", dir)

	return nil
}

// scaffoldConfig writes config.toml from the embedded example when absent,
// replacing the placeholder home with the real home. The App ID placeholder is
// left for the operator to fill.
func scaffoldConfig(ctx context.Context, cfg Config) error {
	_, statErr := os.Stat(cfg.ConfigPath)
	if statErr == nil {
		return nil
	}

	if !errors.Is(statErr, os.ErrNotExist) {
		slog.ErrorContext(ctx, "stat config failed", "err", statErr, "path", cfg.ConfigPath)
		return fmt.Errorf("install: stat config %s: %w", cfg.ConfigPath, statErr)
	}

	rendered := strings.ReplaceAll(exampleConfig, placeholderHome, cfg.Home)
	if err := os.WriteFile(cfg.ConfigPath, []byte(rendered), configFileMode); err != nil {
		slog.ErrorContext(ctx, "write config failed", "err", err, "path", cfg.ConfigPath)
		return fmt.Errorf("install: write config %s: %w", cfg.ConfigPath, err)
	}

	slog.InfoContext(ctx, "scaffolded config", "path", cfg.ConfigPath)

	return nil
}

// ensureSecrets generates the webhook secret and capacity token when absent.
func ensureSecrets(ctx context.Context, dir string) error {
	if err := ensureSecret(ctx, filepath.Join(dir, "webhook-secret")); err != nil {
		return err
	}

	return ensureSecret(ctx, filepath.Join(dir, "capacity-token"))
}

// ensureSecret writes a hex-encoded 32-byte random secret at mode 0600 with no
// trailing newline when the file is absent.
func ensureSecret(ctx context.Context, path string) error {
	_, statErr := os.Stat(path)
	if statErr == nil {
		return nil
	}

	if !errors.Is(statErr, os.ErrNotExist) {
		slog.ErrorContext(ctx, "stat secret failed", "err", statErr, "path", path)
		return fmt.Errorf("install: stat secret %s: %w", path, statErr)
	}

	buf := make([]byte, secretBytes)
	if _, err := rand.Read(buf); err != nil {
		slog.ErrorContext(ctx, "generate secret failed", "err", err, "path", path)
		return fmt.Errorf("install: generate secret %s: %w", path, err)
	}

	encoded := hex.EncodeToString(buf)
	if err := os.WriteFile(path, []byte(encoded), secretFileMode); err != nil {
		slog.ErrorContext(ctx, "write secret failed", "err", err, "path", path)
		return fmt.Errorf("install: write secret %s: %w", path, err)
	}

	slog.InfoContext(ctx, "generated secret", "path", path)

	return nil
}

// ensureWebhookCIDRs fetches GitHub's webhook source ranges and writes them one
// per line as a startup cache. The broker refreshes ranges from GitHub's /meta
// API at runtime, so any failure here is logged at Warn and install continues.
func ensureWebhookCIDRs(ctx context.Context, dir string) {
	path := filepath.Join(dir, "github-webhook-cidrs.txt")
	_, statErr := os.Stat(path)
	if statErr == nil {
		return
	}

	if !errors.Is(statErr, os.ErrNotExist) {
		slog.WarnContext(
			ctx,
			"stat github webhook CIDRs failed; continuing",
			"err",
			statErr,
			"path",
			path,
		)

		return
	}

	cidrs, _, err := webhookcidrs.Fetch(ctx, nil, webhookcidrs.DefaultMetaURL)
	if err != nil {
		slog.WarnContext(ctx, "fetch github webhook CIDRs failed; continuing", "err", err)
		return
	}

	if err := webhookcidrs.WriteCache(path, cidrs); err != nil {
		slog.WarnContext(
			ctx,
			"write github webhook CIDRs failed; continuing",
			"err",
			err,
			"path",
			path,
		)

		return
	}

	slog.InfoContext(ctx, "wrote github webhook CIDRs", "path", path, "count", len(cidrs))
}
