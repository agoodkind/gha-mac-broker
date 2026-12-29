package logging

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseLevel(t *testing.T) {
	if got := ParseLevel("debug"); got != slog.LevelDebug {
		t.Fatalf("ParseLevel(debug) = %v, want DEBUG", got)
	}

	if got := ParseLevel("unknown"); got != slog.LevelInfo {
		t.Fatalf("ParseLevel(unknown) = %v, want INFO", got)
	}
}

func TestSetupFileWritesBoundedJSON(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })

	logPath := filepath.Join(t.TempDir(), "gha-mac-broker.log")
	closer := SetupFile(logPath, slog.LevelInfo)
	if closer == nil {
		t.Fatal("SetupFile returned nil closer")
	}

	slog.Info("daemon log probe", "worker", 1)
	if err := closer.Close(); err != nil {
		t.Fatalf("close daemon logger: %v", err)
	}

	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read daemon log: %v", err)
	}

	if !strings.Contains(string(data), `"msg":"daemon log probe"`) {
		t.Fatalf("daemon log missing probe entry: %s", string(data))
	}

	rot := RotationConfig()
	if rot.MaxSizeMB != brokerLogMaxSizeMB ||
		rot.MaxBackups != brokerLogMaxBackups ||
		rot.MaxAgeDays != brokerLogMaxAgeDays {
		t.Fatalf("unexpected rotation config: %+v", rot)
	}
}
