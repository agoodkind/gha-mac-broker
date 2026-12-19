package golden

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var errTarPathEscape = errors.New("escapes runner dir")

// ExtractRunnerTarball extracts a gzip-compressed tar stream into destDir.
//
// Every entry path, symlink target, and hardlink source is validated against
// the cleaned destination root before any filesystem operation runs, and
// regular files open with O_NOFOLLOW.
//
// Example:
//
//	if err := golden.ExtractRunnerTarball(ctx, gzStream, destDir, 0o755); err != nil {
//		return err
//	}
func ExtractRunnerTarball(
	ctx context.Context,
	gzStream io.Reader,
	destDir string,
	dirMode os.FileMode,
) error {
	cleanDest := filepath.Clean(destDir)
	if err := os.MkdirAll(cleanDest, dirMode); err != nil {
		slog.ErrorContext(ctx, "create runner dir failed", "err", err, "dir", cleanDest)

		return fmt.Errorf("golden-provision: create runner dir %s: %w", cleanDest, err)
	}

	gzipReader, err := gzip.NewReader(gzStream)
	if err != nil {
		slog.ErrorContext(ctx, "open runner gzip failed", "err", err)

		return fmt.Errorf("golden-provision: open runner gzip: %w", err)
	}

	defer func() { _ = gzipReader.Close() }()
	tarReader := tar.NewReader(gzipReader)

	for {
		header, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			slog.ErrorContext(ctx, "read runner tar failed", "err", err)

			return fmt.Errorf("golden-provision: read runner tar: %w", err)
		}

		if filepath.Clean(header.Name) == "." {
			continue
		}

		target, err := safeJoin(ctx, cleanDest, header.Name)
		if err != nil {
			return err
		}

		if err := extractTarEntry(ctx, tarReader, header, cleanDest, target, dirMode); err != nil {
			return err
		}
	}
}

func safeJoin(ctx context.Context, destDir, name string) (string, error) {
	cleanDest := filepath.Clean(destDir)
	cleanName := filepath.Clean(name)
	if filepath.IsAbs(cleanName) || cleanName == ".." ||
		strings.HasPrefix(cleanName, ".."+string(os.PathSeparator)) {
		escapeErr := fmt.Errorf("tar entry %q: %w", name, errTarPathEscape)
		slog.ErrorContext(ctx, "tar entry escapes runner dir", "err", escapeErr, "dir", cleanDest)

		return "", fmt.Errorf("golden-provision: %w", escapeErr)
	}

	target := filepath.Join(cleanDest, cleanName)
	if !strings.HasPrefix(target, cleanDest+string(os.PathSeparator)) {
		escapeErr := fmt.Errorf("tar entry %q: %w", name, errTarPathEscape)
		slog.ErrorContext(ctx, "tar entry escapes runner dir", "err", escapeErr, "dir", cleanDest)

		return "", fmt.Errorf("golden-provision: %w", escapeErr)
	}

	return target, nil
}

func extractTarEntry(
	ctx context.Context,
	tarReader io.Reader,
	header *tar.Header,
	destDir string,
	target string,
	dirMode os.FileMode,
) error {
	entryMode := header.FileInfo().Mode().Perm()
	switch header.Typeflag {
	case tar.TypeDir:
		if err := os.MkdirAll(target, entryMode); err != nil {
			slog.ErrorContext(ctx, "create tar dir failed", "err", err, "target", target)

			return fmt.Errorf("golden-provision: create dir %s: %w", target, err)
		}

		return nil
	case tar.TypeReg:
		return writeTarRegular(ctx, tarReader, target, entryMode, dirMode)
	case tar.TypeSymlink:
		return writeTarSymlink(ctx, destDir, target, header.Linkname, dirMode)
	case tar.TypeLink:
		return writeTarHardlink(ctx, destDir, target, header.Linkname, dirMode)
	default:
		slog.DebugContext(
			ctx,
			"skipping unsupported tar entry type",
			"type",
			header.Typeflag,
			"target",
			target,
		)

		return nil
	}
}

func writeTarRegular(
	ctx context.Context,
	tarReader io.Reader,
	target string,
	mode os.FileMode,
	dirMode os.FileMode,
) error {
	if err := os.MkdirAll(filepath.Dir(target), dirMode); err != nil {
		slog.ErrorContext(ctx, "create tar parent failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: create parent of %s: %w", target, err)
	}

	file, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|syscall.O_NOFOLLOW, mode)
	if err != nil {
		slog.ErrorContext(ctx, "create tar file failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: create %s: %w", target, err)
	}

	if _, err := io.Copy(file, tarReader); err != nil { // #nosec G110 -- trusted release asset
		_ = file.Close()
		slog.ErrorContext(ctx, "write tar file failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: write %s: %w", target, err)
	}

	if err := file.Close(); err != nil {
		slog.ErrorContext(ctx, "close tar file failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: close %s: %w", target, err)
	}

	return nil
}

func writeTarSymlink(
	ctx context.Context,
	destDir string,
	target string,
	linkname string,
	dirMode os.FileMode,
) error {
	if filepath.IsAbs(linkname) {
		return rejectEscapingLink(ctx, "symlink", target, linkname)
	}

	cleanDest := filepath.Clean(destDir)
	destPrefix := cleanDest + string(os.PathSeparator)
	resolved := filepath.Clean(filepath.Join(filepath.Dir(target), linkname))
	if !strings.HasPrefix(resolved, destPrefix) {
		return rejectEscapingLink(ctx, "symlink", target, linkname)
	}

	relTarget, err := filepath.Rel(filepath.Dir(target), resolved)
	if err != nil || filepath.IsAbs(relTarget) {
		return rejectEscapingLink(ctx, "symlink", target, linkname)
	}

	if err := os.MkdirAll(filepath.Dir(target), dirMode); err != nil {
		slog.ErrorContext(ctx, "create symlink parent failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: create parent of %s: %w", target, err)
	}

	_ = os.Remove(target)
	if err := os.Symlink(relTarget, target); err != nil {
		slog.ErrorContext(ctx, "create symlink failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: symlink %s: %w", target, err)
	}

	return nil
}

func writeTarHardlink(
	ctx context.Context,
	destDir string,
	target string,
	linkname string,
	dirMode os.FileMode,
) error {
	if filepath.IsAbs(linkname) {
		return rejectEscapingLink(ctx, "hardlink", target, linkname)
	}

	cleanDest := filepath.Clean(destDir)
	destPrefix := cleanDest + string(os.PathSeparator)
	source := filepath.Clean(filepath.Join(cleanDest, linkname))
	if !strings.HasPrefix(source, destPrefix) {
		return rejectEscapingLink(ctx, "hardlink", target, linkname)
	}

	if err := os.MkdirAll(filepath.Dir(target), dirMode); err != nil {
		slog.ErrorContext(ctx, "create hardlink parent failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: create parent of %s: %w", target, err)
	}

	_ = os.Remove(target)
	if err := os.Link(source, target); err != nil {
		slog.ErrorContext(ctx, "create hardlink failed", "err", err, "target", target)

		return fmt.Errorf("golden-provision: hardlink %s: %w", target, err)
	}

	return nil
}

func rejectEscapingLink(ctx context.Context, kind, target, linkname string) error {
	escapeErr := fmt.Errorf("%s entry %q -> %q: %w", kind, target, linkname, errTarPathEscape)
	slog.ErrorContext(ctx, "tar link escapes runner dir", "err", escapeErr, "kind", kind)

	return fmt.Errorf("golden-provision: %w", escapeErr)
}
