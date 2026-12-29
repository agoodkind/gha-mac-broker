package golden

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/shirou/gopsutil/v4/disk"
)

// ErrInsufficientDiskSpace reports that the Tart storage volume lacks free
// capacity for a remote OCI base image pull.
var ErrInsufficientDiskSpace = errors.New("golden: insufficient free disk space")

func defaultFreeBytesFunc() func(ctx context.Context, path string) (uint64, error) {
	if testing.Testing() {
		return nil
	}

	return diskFreeBytes
}

func (b *Builder) checkRemotePullDiskSpace(ctx context.Context, image string) error {
	if b.freeBytes == nil || b.minFreeBytes == 0 || !strings.ContainsAny(image, "/:") {
		return nil
	}

	path := tartStoragePath()
	free, err := b.freeBytes(ctx, path)
	if err != nil {
		slog.WarnContext(ctx, "free disk check failed; continuing", "err", err, "path", path)

		return nil
	}

	if free < b.minFreeBytes {
		err := fmt.Errorf(
			"%w on %s for remote pull of %s (%d GiB available, need %d GiB)",
			ErrInsufficientDiskSpace,
			path,
			image,
			free>>bytesPerGiBShift,
			b.minFreeBytes>>bytesPerGiBShift,
		)
		slog.ErrorContext(
			ctx,
			"insufficient free disk space for remote golden pull",
			"err",
			err,
			"path",
			path,
		)

		return err
	}

	return nil
}

func tartStoragePath() string {
	if tartHome := strings.TrimSpace(os.Getenv("TART_HOME")); tartHome != "" {
		return tartHome
	}

	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return home
	}

	return "/"
}

func diskFreeBytes(ctx context.Context, path string) (uint64, error) {
	usage, err := disk.UsageWithContext(ctx, path)
	if err != nil {
		slog.WarnContext(ctx, "disk usage check failed", "err", err, "path", path)

		return 0, fmt.Errorf("disk usage %s: %w", path, err)
	}

	return usage.Free, nil
}

// pruneOldGoldens removes older gha-golden-* VMs when the cached golden count
// exceeds budget, always preserving keepGolden and skipping scratch VMs.
func (b *Builder) pruneOldGoldens(ctx context.Context, keepGolden string, budget int) {
	if budget <= 0 {
		return
	}

	names, err := b.vm.List(ctx)
	if err != nil {
		slog.WarnContext(ctx, "list VMs for golden prune failed", "err", err)

		return
	}

	others := make([]string, 0, len(names))
	for _, name := range names {
		if name == keepGolden || !isPermanentGoldenName(name) {
			continue
		}

		others = append(others, name)
	}

	allowedOthers := budget - 1
	if len(others) <= allowedOthers {
		return
	}

	slices.Sort(others)

	pruned := make([]string, 0, len(others)-allowedOthers)
	for _, stale := range others[:len(others)-allowedOthers] {
		if err := b.vm.Delete(ctx, stale); err != nil {
			slog.WarnContext(ctx, "prune old golden failed", "err", err, "golden", stale)

			continue
		}

		pruned = append(pruned, stale)
	}

	if len(pruned) > 0 {
		slog.InfoContext(
			ctx,
			"pruned old golden images over budget",
			"pruned",
			pruned,
			"keep",
			keepGolden,
			"budget",
			budget,
		)
	}
}

func isPermanentGoldenName(name string) bool {
	if !strings.HasPrefix(name, "gha-golden-") {
		return false
	}

	return !strings.Contains(name, "-build") &&
		!strings.HasSuffix(name, goldenStagingSuffix) &&
		!strings.Contains(name, "-fpcheck-")
}
