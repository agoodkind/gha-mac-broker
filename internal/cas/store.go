// Package cas implements a concurrency-safe disk-backed LLVM/Xcode compilation
// cache (CASDBService and KeyValueDB) and the local Unix-socket proxy that
// forwards compiler plugin requests to a remote broker endpoint.
package cas

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

	"goodkind.io/gha-mac-broker/internal/casproto"
	"goodkind.io/gha-mac-broker/internal/kvproto"
	"google.golang.org/protobuf/proto"
)

const (
	blobHashDomain   = "cas-blob:v1:"
	objectHashDomain = "cas-object:v1:"
	kvHashDomain     = "cas-kv:v1:"

	blobsSubdir   = "blobs"
	objectsSubdir = "objects"
	kvSubdir      = "kv"
	tmpSubdir     = "tmp"

	// dirMode and fileMode restrict cache contents to the broker user because
	// compiled objects contain private repository code.
	dirMode  = 0o750
	fileMode = 0o600

	// touchMinAge throttles mtime updates on cache hits so hot objects do not
	// dirty filesystem metadata on every compiler lookup.
	touchMinAge = time.Hour

	// staleTmpAge bounds how long an abandoned temp file survives before Prune
	// removes it (for example after a hard host power loss mid-write).
	staleTmpAge = time.Hour

	// DefaultMaxBytes caps the host CAS store at 50 GiB when config leaves
	// max_bytes unset.
	DefaultMaxBytes int64 = 50 << 30

	// DefaultEvictionInterval sets the periodic background prune cadence.
	DefaultEvictionInterval = 10 * time.Minute

	evictLowWaterPercent = 85
	percentDenominator   = 100
	hashByteLen          = sha256.Size
)

var (
	errRootDirRequired    = errors.New("cas store: root directory is required")
	errEmptyKVKey         = errors.New("put value: empty key")
	errInvalidCASIDLength = errors.New("cas id length mismatch")
	errEvictionPanic      = errors.New("cas eviction loop panic")
)

// Store persists content-addressed blobs, CAS objects, and action-cache KV
// entries under a root directory using atomic temp-file renames.
//
// Example layout under /Users/you/Library/Caches/gha-mac-broker/cas:
//
//	blobs/9f/9f86d081...
//	objects/4b/4b227777...
//	kv/e3/e3b0c442...
//	tmp/cas-12345
type Store struct {
	clients    *clients
	ledger     *ledger
	started    time.Time
	actions    *counters
	blobs      *counters
	objects    *counters
	rootDir    string
	blobsDir   string
	objectsDir string
	kvDir      string
	tmpDir     string
	now        func() time.Time
}

// PruneResult summarizes one LRU eviction pass.
type PruneResult struct {
	BytesBefore int64
	BytesAfter  int64
	EvictedKV   int
	EvictedCAS  int
	RemovedTemp int
}

// NewStore prepares the sharded directory tree under rootDir and returns a
// concurrency-safe Store.
//
// An empty rootDir returns an error instead of writing relative to the current
// working directory.
//
// Example:
//
//	store, err := cas.NewStore("/var/cache/lmd-cas")
//	if err != nil {
//		return err
//	}
func NewStore(rootDir string) (*Store, error) {
	if rootDir == "" {
		return nil, errRootDirRequired
	}

	store := &Store{
		clients:    new(clients),
		ledger:     newLedger(),
		started:    time.Time{},
		actions:    new(counters),
		blobs:      new(counters),
		objects:    new(counters),
		rootDir:    rootDir,
		blobsDir:   filepath.Join(rootDir, blobsSubdir),
		objectsDir: filepath.Join(rootDir, objectsSubdir),
		kvDir:      filepath.Join(rootDir, kvSubdir),
		tmpDir:     filepath.Join(rootDir, tmpSubdir),
		now:        time.Now,
	}

	for _, dir := range []string{
		store.rootDir,
		store.blobsDir,
		store.objectsDir,
		store.kvDir,
		store.tmpDir,
	} {
		if err := os.MkdirAll(dir, dirMode); err != nil {
			slog.Error("cas store mkdir failed", "err", err, "dir", dir)

			return nil, fmt.Errorf("cas store: mkdir %q: %w", dir, err)
		}
	}

	store.started = store.now().UTC()

	return store, nil
}

// HashBlob returns the 32-byte domain-separated SHA-256 digest for a raw blob.
//
// The domain prefix isolates blob digests from object and KV digests even when
// payloads match byte-for-byte.
//
// Example:
//
//	digest := cas.HashBlob([]byte("object bytes"))
//	fmt.Println(len(digest)) // 32
func HashBlob(data []byte) []byte {
	hasher := sha256.New()
	_, _ = hasher.Write([]byte(blobHashDomain))
	_, _ = hasher.Write(data)

	return hasher.Sum(nil)
}

// HashObject returns the 32-byte domain-separated SHA-256 digest for a CAS
// object containing blob bytes and ordered child CASDataID references.
//
// Length-prefixing the blob and each reference makes the digest unambiguous.
//
// Example:
//
//	digest := cas.HashObject([]byte("node"), [][]byte{childID})
//	fmt.Println(len(digest)) // 32
func HashObject(blob []byte, refs [][]byte) []byte {
	hasher := sha256.New()
	_, _ = hasher.Write([]byte(objectHashDomain))
	writeLengthPrefixed(hasher, blob)
	var countBuf [8]byte
	binary.BigEndian.PutUint64(countBuf[:], uint64(len(refs)))
	_, _ = hasher.Write(countBuf[:])

	for _, ref := range refs {
		writeLengthPrefixed(hasher, ref)
	}

	return hasher.Sum(nil)
}

// HashKey returns the 32-byte domain-separated SHA-256 digest for an action
// cache key.
//
// The fixed-length digest maps arbitrary compiler action keys onto sharded
// filesystem paths.
//
// Example:
//
//	digest := cas.HashKey([]byte("action-key"))
//	fmt.Println(len(digest)) // 32
func HashKey(key []byte) []byte {
	hasher := sha256.New()
	_, _ = hasher.Write([]byte(kvHashDomain))
	_, _ = hasher.Write(key)

	return hasher.Sum(nil)
}

// SaveBlob writes raw blob bytes into the content-addressed store and returns
// the resulting CASDataID bytes.
//
// Existing blobs are touched lazily and returned without rewriting the file.
//
// Example:
//
//	casID, err := store.SaveBlob([]byte("compiled bytes"))
//	if err != nil {
//		return err
//	}
func (s *Store) SaveBlob(data []byte) ([]byte, error) {
	return s.saveBlob(new(upload), data)
}

// LoadBlob returns the raw blob bytes for casID.
//
// When casID is absent from blobs/, LoadBlob checks objects/ so wire-compatible
// Save/Get and Put/Load callers interoperate.
//
// Example:
//
//	data, found, err := store.LoadBlob(casID)
//	if err != nil || !found {
//		return err
//	}
func (s *Store) LoadBlob(casID []byte) ([]byte, bool, error) {
	if len(casID) != hashByteLen {
		return nil, false, nil
	}

	blobPath, err := s.shardedPath(s.blobsDir, casID)
	if err != nil {
		return nil, false, err
	}

	data, found, err := s.readFileAndTouch(blobPath)
	if err != nil {
		slog.Warn("cas load blob failed", "err", err, "path", blobPath)

		return nil, false, fmt.Errorf("load blob: %w", err)
	}

	if found {
		return data, true, nil
	}

	obj, objFound, objErr := s.getObjectDirect(casID)
	if objErr != nil || !objFound {
		return nil, false, objErr
	}

	return obj.GetBlob().GetData(), true, nil
}

// PutObject stores a CAS object (inline blob bytes plus child references) and
// returns its CASDataID bytes.
//
// Identical objects deduplicate without rewriting existing files on disk.
//
// Example:
//
//	casID, err := store.PutObject([]byte("payload"), [][]byte{refID})
//	if err != nil {
//		return err
//	}
func (s *Store) PutObject(blob []byte, refs [][]byte) ([]byte, error) {
	return s.putObject(new(upload), blob, refs)
}

// GetObject loads a CAS object by casID.
//
// When casID is absent from objects/, GetObject falls back to blobs/ and wraps
// the raw blob with zero references.
//
// Example:
//
//	obj, found, err := store.GetObject(casID)
//	if err != nil || !found {
//		return err
//	}
func (s *Store) GetObject(casID []byte) (*casproto.CASObject, bool, error) {
	if len(casID) != hashByteLen {
		return nil, false, nil
	}

	obj, found, err := s.getObjectDirect(casID)
	if err != nil || found {
		return obj, found, err
	}

	blobPath, pathErr := s.shardedPath(s.blobsDir, casID)
	if pathErr != nil {
		return nil, false, pathErr
	}

	data, blobFound, blobErr := s.readFileAndTouch(blobPath)
	if blobErr != nil {
		slog.Warn("cas get object blob fallback failed", "err", blobErr, "path", blobPath)

		return nil, false, fmt.Errorf("get object blob fallback: %w", blobErr)
	}

	if !blobFound {
		return nil, false, nil
	}

	return &casproto.CASObject{
		Blob:       &casproto.CASBytes{Contents: &casproto.CASBytes_Data{Data: data}},
		References: nil,
	}, true, nil
}

// PutValue persists an action-cache entry in lenient mode.
//
// When key already exists, the first written value is kept so non-deterministic
// actions cannot churn or fail concurrent builds.
//
// Example:
//
//	err := store.PutValue(key, &kvproto.Value{Entries: map[string][]byte{"o": id}})
//	if err != nil {
//		return err
//	}
func (s *Store) PutValue(key []byte, value *kvproto.Value) error {
	return s.putValue(new(upload), key, value)
}

// GetValue loads an action-cache entry by key.
//
// Corrupt entries are removed and treated as a cache miss so the compiler
// recomputes cleanly.
//
// Example:
//
//	val, found, err := store.GetValue(key)
//	if err != nil || !found {
//		return err
//	}
func (s *Store) GetValue(key []byte) (*kvproto.Value, bool, error) {
	if len(key) == 0 {
		return nil, false, nil
	}

	kvPath, err := s.shardedPath(s.kvDir, HashKey(key))
	if err != nil {
		return nil, false, err
	}

	raw, found, err := s.readFileAndTouch(kvPath)
	if err != nil {
		slog.Warn("cas get kv value failed", "err", err, "path", kvPath)

		return nil, false, fmt.Errorf("get value: %w", err)
	}

	if !found {
		return nil, false, nil
	}

	var val kvproto.Value
	if err := proto.Unmarshal(raw, &val); err != nil {
		slog.Warn("cas corrupt kv entry removed", "err", err, "path", kvPath)
		s.dropCorrupt(kvPath)

		return nil, false, nil
	}

	return &val, true, nil
}

// StartEvictionLoop periodically enforces maxBytes in the background until ctx
// is canceled and returns a channel closed when the loop exits.
//
// A non-positive maxBytes disables eviction and returns an already-closed
// channel; a non-positive interval defaults to DefaultEvictionInterval.
//
// Example:
//
//	// Every 10 minutes, excess CAS and KV entries evict down to 85% of maxBytes.
//	// Canceling ctx stops the ticker and closes done after any in-flight pass finishes.
//	ctx, cancel := context.WithCancel(context.Background())
//	done := store.StartEvictionLoop(ctx, cas.DefaultMaxBytes, cas.DefaultEvictionInterval)
//	cancel()
//	<-done
func (s *Store) StartEvictionLoop(
	ctx context.Context,
	maxBytes int64,
	interval time.Duration,
) <-chan struct{} {
	done := make(chan struct{})
	if maxBytes <= 0 {
		close(done)

		return done
	}

	if interval <= 0 {
		interval = DefaultEvictionInterval
	}

	go func() {
		defer close(done)
		defer func() {
			if rec := recover(); rec != nil {
				slog.ErrorContext(
					ctx,
					"cas eviction loop panic recovered",
					"err",
					fmt.Errorf("%w: %v", errEvictionPanic, rec),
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
				s.runEvictionPass(ctx, maxBytes)
			}
		}
	}()

	return done
}

// Prune removes stale staging files and evicts least-recently-used entries down
// to 85% of maxBytes whenever total disk usage exceeds maxBytes.
//
// Entries evict in oldest-modTime order across KV and CAS, breaking equal
// timestamp ties by removing KV entries first.
//
// Example:
//
//	res, err := store.Prune(ctx, cas.DefaultMaxBytes)
//	if err != nil {
//		return err
//	}
//	fmt.Println(res.BytesAfter)
func (s *Store) Prune(ctx context.Context, maxBytes int64) (PruneResult, error) {
	result, err := s.prune(ctx, maxBytes)
	s.recordPrune(result, err)

	return result, err
}

func (s *Store) saveBlob(item *upload, data []byte) ([]byte, error) {
	casID := HashBlob(data)
	dstPath, err := s.shardedPath(s.blobsDir, casID)
	if err != nil {
		return nil, err
	}

	if err := s.publish(item, dstPath, data); err != nil {
		slog.Warn("cas save blob failed", "err", err, "path", dstPath)

		return nil, fmt.Errorf("save blob: %w", err)
	}

	return casID, nil
}

func (s *Store) putObject(item *upload, blob []byte, refs [][]byte) ([]byte, error) {
	casID := HashObject(blob, refs)
	dstPath, err := s.shardedPath(s.objectsDir, casID)
	if err != nil {
		return nil, err
	}

	protoRefs := make([]*casproto.CASDataID, 0, len(refs))
	for _, ref := range refs {
		protoRefs = append(protoRefs, &casproto.CASDataID{Id: append([]byte(nil), ref...)})
	}

	record := &casproto.CASObject{
		Blob:       &casproto.CASBytes{Contents: &casproto.CASBytes_Data{Data: blob}},
		References: protoRefs,
	}
	encoded, err := proto.Marshal(record)
	if err != nil {
		slog.Warn("cas marshal object failed", "err", err)

		return nil, fmt.Errorf("marshal cas object: %w", err)
	}

	if err := s.publish(item, dstPath, encoded); err != nil {
		slog.Warn("cas put object failed", "err", err, "path", dstPath)

		return nil, fmt.Errorf("put object: %w", err)
	}

	return casID, nil
}

func (s *Store) putValue(item *upload, key []byte, value *kvproto.Value) error {
	if len(key) == 0 {
		return errEmptyKVKey
	}

	dstPath, err := s.shardedPath(s.kvDir, HashKey(key))
	if err != nil {
		return err
	}

	encoded, err := proto.Marshal(value)
	if err != nil {
		slog.Warn("cas marshal kv value failed", "err", err)

		return fmt.Errorf("marshal kv value: %w", err)
	}

	if err := s.publish(item, dstPath, encoded); err != nil {
		slog.Warn("cas put kv value failed", "err", err, "path", dstPath)

		return fmt.Errorf("put value: %w", err)
	}

	return nil
}

func (s *Store) prune(ctx context.Context, maxBytes int64) (PruneResult, error) {
	var result PruneResult
	var err error
	result.RemovedTemp, err = s.cleanStaleTempFiles()
	if err != nil {
		return result, err
	}

	if maxBytes <= 0 {
		return result, nil
	}

	entries, totalBytes, err := s.scanEntries(ctx)
	if err != nil {
		return result, err
	}

	result.BytesBefore = totalBytes
	result.BytesAfter = totalBytes
	if totalBytes <= maxBytes {
		return result, nil
	}

	sort.Slice(
		entries,
		func(i, j int) bool {
			if !entries[i].modTime.Equal(entries[j].modTime) {
				return entries[i].modTime.Before(entries[j].modTime)
			}

			return entries[i].isKV && !entries[j].isKV
		},
	)

	lowWater := evictionTarget(maxBytes)
	remaining := totalBytes

	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			result.BytesAfter = remaining
			slog.WarnContext(ctx, "cas prune canceled", "err", err)

			return result, fmt.Errorf("prune canceled: %w", err)
		}

		if remaining <= lowWater {
			break
		}

		removed, removeErr := s.removeEntry(entry.path)
		if removeErr != nil {
			result.BytesAfter = remaining

			return result, removeErr
		}

		if !removed {
			continue
		}

		remaining -= entry.size
		if entry.isKV {
			result.EvictedKV++
		} else {
			result.EvictedCAS++
		}
	}

	result.BytesAfter = remaining
	slog.DebugContext(
		ctx,
		"cas prune finished",
		"bytes_before",
		result.BytesBefore,
		"bytes_after",
		result.BytesAfter,
		"evicted_kv",
		result.EvictedKV,
		"evicted_cas",
		result.EvictedCAS,
	)

	return result, nil
}

type cacheEntry struct {
	path    string
	size    int64
	modTime time.Time
	isKV    bool
}

func (s *Store) runEvictionPass(ctx context.Context, maxBytes int64) {
	res, err := s.Prune(ctx, maxBytes)
	if err != nil {
		slog.WarnContext(ctx, "cas eviction failed", "err", err)

		return
	}

	if res.EvictedKV > 0 || res.EvictedCAS > 0 || res.RemovedTemp > 0 {
		slog.InfoContext(
			ctx,
			"cas eviction completed",
			"bytes_before",
			res.BytesBefore,
			"bytes_after",
			res.BytesAfter,
			"evicted_kv",
			res.EvictedKV,
			"evicted_cas",
			res.EvictedCAS,
			"removed_temp",
			res.RemovedTemp,
		)
	}
}

func (s *Store) getObjectDirect(casID []byte) (*casproto.CASObject, bool, error) {
	if len(casID) != hashByteLen {
		return nil, false, nil
	}

	objPath, err := s.shardedPath(s.objectsDir, casID)
	if err != nil {
		return nil, false, err
	}

	raw, found, err := s.readFileAndTouch(objPath)
	if err != nil {
		slog.Warn("cas get object failed", "err", err, "path", objPath)

		return nil, false, fmt.Errorf("get object: %w", err)
	}

	if !found {
		return nil, false, nil
	}

	var obj casproto.CASObject
	if err := proto.Unmarshal(raw, &obj); err != nil {
		// Drop corrupt entries so the compiler recomputes cleanly on cache miss.
		slog.Warn("cas corrupt object removed", "err", err, "path", objPath)
		s.dropCorrupt(objPath)

		return nil, false, nil
	}

	return &obj, true, nil
}

func (s *Store) scanEntries(ctx context.Context) ([]cacheEntry, int64, error) {
	var entries []cacheEntry
	var totalBytes int64
	roots := []struct {
		dir  string
		isKV bool
	}{
		{dir: s.kvDir, isKV: true},
		{dir: s.objectsDir, isKV: false},
		{dir: s.blobsDir, isKV: false},
	}

	for _, root := range roots {
		err := filepath.WalkDir(
			root.dir,
			func(path string, entry fs.DirEntry, walkErr error) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}

				if walkErr != nil {
					if errors.Is(walkErr, os.ErrNotExist) {
						return nil
					}

					return walkErr
				}

				if entry.IsDir() {
					return nil
				}

				info, statErr := entry.Info()
				if statErr != nil {
					if errors.Is(statErr, os.ErrNotExist) {
						return nil
					}

					slog.WarnContext(ctx, "cas entry stat failed", "err", statErr, "path", path)

					return fmt.Errorf("stat entry %q: %w", path, statErr)
				}

				size := info.Size()
				totalBytes += size
				entries = append(
					entries,
					cacheEntry{
						path:    path,
						size:    size,
						modTime: info.ModTime(),
						isKV:    root.isKV,
					},
				)

				return nil
			},
		)
		if err != nil {
			slog.WarnContext(ctx, "cas scan entries failed", "err", err, "dir", root.dir)

			return nil, 0, fmt.Errorf("scan cas entries: %w", err)
		}
	}

	return entries, totalBytes, nil
}

func (s *Store) cleanStaleTempFiles() (int, error) {
	dirEntries, err := os.ReadDir(s.tmpDir)
	if err != nil {
		slog.Warn("cas staging cleanup failed", "err", err)

		return 0, fmt.Errorf("read cache staging directory: %w", err)
	}

	cutoff := s.now().Add(-staleTmpAge)
	removed := 0

	for _, entry := range dirEntries {
		if entry.IsDir() {
			continue
		}

		info, infoErr := entry.Info()
		if infoErr != nil || !info.ModTime().Before(cutoff) {
			continue
		}

		if err := os.Remove(filepath.Join(s.tmpDir, entry.Name())); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}

			return removed, fmt.Errorf("clean cache staging directory: %w", err)
		}

		removed++
	}

	return removed, nil
}

func (s *Store) shardedPath(baseDir string, digest []byte) (string, error) {
	if len(digest) != hashByteLen {
		slog.Warn(
			"cas id length mismatch",
			"err",
			errInvalidCASIDLength,
			"got",
			len(digest),
			"want",
			hashByteLen,
		)

		return "", fmt.Errorf(
			"%w: got %d, want %d",
			errInvalidCASIDLength,
			len(digest),
			hashByteLen,
		)
	}

	hexID := hex.EncodeToString(digest)

	return filepath.Join(baseDir, hexID[:2], hexID), nil
}

func (s *Store) existsAndTouch(path string) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}

	s.touchIfStale(path, info.ModTime())

	return true
}

func (s *Store) readFileAndTouch(path string) ([]byte, bool, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}

		slog.Warn("cas stat failed", "err", err, "path", path)

		return nil, false, fmt.Errorf("stat %q: %w", path, err)
	}

	// #nosec G304 -- path is derived strictly from a hex-encoded SHA-256 digest under Store.rootDir.
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}

		slog.Warn("cas read failed", "err", err, "path", path)

		return nil, false, fmt.Errorf("read %q: %w", path, err)
	}

	s.touchIfStale(path, info.ModTime())

	return data, true, nil
}

func (s *Store) touchIfStale(path string, modTime time.Time) {
	now := s.now()
	if now.Sub(modTime) < touchMinAge {
		return
	}

	_ = os.Chtimes(path, now, now)
}

func (s *Store) writeFileAtomic(dstPath string, payload []byte, item *upload) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), dirMode); err != nil {
		slog.Warn("cas mkdir shard failed", "err", err, "path", dstPath)

		return fmt.Errorf("mkdir shard: %w", err)
	}

	tmpFile, err := os.CreateTemp(s.tmpDir, "cas-*")
	if err != nil {
		slog.Warn("cas create temp failed", "err", err, "dir", s.tmpDir)

		return fmt.Errorf("create temp: %w", err)
	}

	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(fileMode); err != nil {
		_ = tmpFile.Close()
		slog.Warn("cas chmod temp failed", "err", err, "path", tmpPath)

		return fmt.Errorf("chmod temp: %w", err)
	}

	if _, err := tmpFile.Write(payload); err != nil {
		_ = tmpFile.Close()
		slog.Warn("cas write temp failed", "err", err, "path", tmpPath)

		return fmt.Errorf("write temp: %w", err)
	}

	if err := tmpFile.Close(); err != nil {
		slog.Warn("cas close temp failed", "err", err, "path", tmpPath)

		return fmt.Errorf("close temp: %w", err)
	}

	if item.repo != "" {
		if err := markOwner(tmpPath, item.repo); err != nil {
			return err
		}
	}

	// Serialize admission and publication only. Other writers can stage files concurrently.
	s.ledger.mu.Lock()
	defer s.ledger.mu.Unlock()
	if s.existsAndTouch(dstPath) {
		item.duplicate = true

		return nil
	}

	size := int64(len(payload))
	usage := s.ledger.usage.Repositories[item.repo]
	if usage.Limit > 0 && size > usage.Limit-usage.Bytes {
		return errQuota
	}

	if err := os.Rename(tmpPath, dstPath); err != nil {
		slog.Warn("cas rename temp failed", "err", err, "dst", dstPath)

		return fmt.Errorf("rename temp: %w", err)
	}

	s.ledger.adjust(dstPath, item.repo, 1, size)
	cleanup = false

	return nil
}

func writeLengthPrefixed(writer io.Writer, payload []byte) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(payload)))
	_, _ = writer.Write(lenBuf[:])
	_, _ = writer.Write(payload)
}
