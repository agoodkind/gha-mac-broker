package cas

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

const (
	// CommandProxy is the CLI subcommand name handled by RunProxyCLI.
	CommandProxy = "cas-proxy"

	casTokenEnvVar = "CAS_AUTH_TOKEN" // #nosec G101 -- environment variable name only.
)

// RunProxyCLI parses cas-proxy flags and runs the local Unix-socket gRPC proxy
// until SIGINT, SIGTERM, or ctx cancellation.
//
// Authentication reads -token-file first and falls back to CAS_AUTH_TOKEN.
//
// Example:
//
//	err := cas.RunProxyCLI(ctx, []string{
//		"-socket", "/tmp/swift-mk-cas.sock",
//		"-upstream", "http://<gateway-ip>:8081",
//		"-ready-file", "/tmp/swift-mk-cas.ready",
//	})
//	if err != nil {
//		return err
//	}
func RunProxyCLI(ctx context.Context, args []string) error {
	flagSet := flag.NewFlagSet("cas-proxy", flag.ExitOnError)
	socketPath := flagSet.String(
		"socket",
		"",
		"local Unix domain socket path for libToolchainCASPlugin.dylib",
	)
	upstreamURL := flagSet.String(
		"upstream",
		"",
		"remote broker base URL (for example http://<gateway-ip>:8081)",
	)
	tokenFile := flagSet.String(
		"token-file",
		"",
		"file holding the Bearer token (falls back to CAS_AUTH_TOKEN)",
	)
	readyFile := flagSet.String(
		"ready-file",
		"",
		"file written atomically once the Unix socket is accepting connections",
	)
	fallbackDir := flagSet.String(
		"fallback-dir",
		"",
		"optional runner-local CAS directory used if upstream is unreachable",
	)
	if err := flagSet.Parse(args); err != nil {
		slog.ErrorContext(ctx, "cas-proxy flag parse failed", "err", err)

		return fmt.Errorf("cas-proxy flags: %w", err)
	}

	token, err := resolveToken(ctx, *tokenFile)
	if err != nil {
		return err
	}

	sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := ServeProxy(
		sigCtx,
		ProxyOptions{
			SocketPath:  *socketPath,
			UpstreamURL: *upstreamURL,
			BearerToken: token,
			ReadyFile:   *readyFile,
			FallbackDir: *fallbackDir,
			HTTPClient:  nil,
		},
	); err != nil {
		slog.ErrorContext(ctx, "cas-proxy serve failed", "err", err)

		return fmt.Errorf("cas-proxy serve: %w", err)
	}

	return nil
}

func resolveToken(ctx context.Context, tokenFile string) (string, error) {
	if tokenFile != "" {
		// #nosec G304 -- operator-supplied credential file path.
		raw, err := os.ReadFile(tokenFile)
		if err != nil {
			slog.ErrorContext(
				ctx,
				"cas-proxy read token file failed",
				"err",
				err,
				"path",
				tokenFile,
			)

			return "", fmt.Errorf("cas-proxy read token file: %w", err)
		}

		return strings.TrimSpace(string(raw)), nil
	}

	return strings.TrimSpace(os.Getenv(casTokenEnvVar)), nil
}
