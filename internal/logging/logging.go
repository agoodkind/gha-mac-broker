// Package logging configures process-wide structured logging through gklog.
package logging

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"goodkind.io/gha-mac-broker/internal/version"
	"goodkind.io/gklog"
)

// LevelEnv overrides the default log level when set.
const LevelEnv = "GHA_MAC_BROKER_LOG"

// FileEnv overrides the rotating daemon log path when set.
const FileEnv = "GHA_MAC_BROKER_LOG_FILE"

const (
	brokerLogMaxSizeMB  = 10
	brokerLogMaxBackups = 3
	brokerLogMaxAgeDays = 7
	brokerLogDirMode    = 0o755
)

var logLevelNames = map[string]slog.Level{
	"DEBUG":   slog.LevelDebug,
	"INFO":    slog.LevelInfo,
	"WARN":    slog.LevelWarn,
	"WARNING": slog.LevelWarn,
	"ERROR":   slog.LevelError,
}

// ParseLevel maps a GHA_MAC_BROKER_LOG value to a slog level.
//
// Recognized names (case-insensitive, surrounding whitespace ignored) select
// the matching level. Unrecognized or empty values default to INFO.
//
// Example output for "warn":
//
//	WARN
func ParseLevel(raw string) slog.Level {
	if level, ok := logLevelNames[strings.ToUpper(strings.TrimSpace(raw))]; ok {
		return level
	}

	return slog.LevelInfo
}

// RotationConfig returns the bounded rotation policy for the serve daemon log.
//
// Each active log file rotates at 10 MB, retains up to 3 compressed backups,
// and expires backups after 7 days.
//
// Example configuration:
//
//	RotationConfig{MaxSizeMB: 10, MaxBackups: 3, MaxAgeDays: 7}
func RotationConfig() gklog.RotationConfig {
	return gklog.RotationConfig{
		MaxSizeMB:  brokerLogMaxSizeMB,
		MaxBackups: brokerLogMaxBackups,
		MaxAgeDays: brokerLogMaxAgeDays,
		Compress:   nil,
		LocalTime:  nil,
	}
}

// SetupDaemon installs the bounded gklog.FileJSON handler for the serve daemon.
//
// SetupDaemon returns nil when running under go test or when no daemon log path
// is resolved, leaving the existing stderr logger intact.
//
// Example path:
//
//	/Users/agoodkind/Library/Logs/gha-mac-broker.log
func SetupDaemon() io.Closer {
	if testing.Testing() && strings.TrimSpace(os.Getenv(FileEnv)) == "" {
		return nil
	}

	return SetupFile(defaultDaemonLogPath(), ParseLevel(os.Getenv(LevelEnv)))
}

// SetupFile installs a rotating gklog.FileJSON handler at path.
//
// SetupFile creates parent directories with mode 0755 and returns nil when path
// is empty or directory creation fails.
//
// Example path:
//
//	/Users/agoodkind/Library/Logs/gha-mac-broker.log
func SetupFile(path string, level slog.Level) io.Closer {
	if path == "" {
		return nil
	}

	if err := os.MkdirAll(filepath.Dir(path), brokerLogDirMode); err != nil {
		slog.Warn("create daemon log dir failed; keeping stderr logging", "err", err, "path", path)

		return nil
	}

	handler := gklog.FileJSON(path, level, RotationConfig())
	logger, closer := gklog.New(gklog.Config{
		BuildVersion: version.Version,
		Handlers:     []slog.Handler{handler},
	})
	slog.SetDefault(logger)

	return closer
}

func defaultDaemonLogPath() string {
	if override := strings.TrimSpace(os.Getenv(FileEnv)); override != "" {
		return override
	}

	if runtime.GOOS != "darwin" {
		return ""
	}

	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}

	return filepath.Join(home, "Library", "Logs", "gha-mac-broker.log")
}
