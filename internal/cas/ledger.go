package cas

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/pkg/xattr"
	"github.com/shirou/gopsutil/v4/disk"
)

const ownerAttribute = "user.gha-mac-broker.repository"

var errQuota = errors.New("repository cache quota exceeded")

type upload struct {
	repo      string
	duplicate bool
}

type ledger struct {
	mu    sync.Mutex
	usage Storage
}

// Usage counts stored entries and their logical bytes.
type Usage struct {
	Entries   int64  `json:"entries"`
	Bytes     int64  `json:"bytes"`
	Limit     int64  `json:"limit_bytes,omitempty"`
	Remaining *int64 `json:"remaining_bytes"`
}

// Storage reports quota use and available space on the cache volume.
type Storage struct {
	Total                   Usage            `json:"total"`
	ByKind                  map[string]Usage `json:"by_kind"`
	Repositories            map[string]Usage `json:"repositories"`
	Unassigned              Usage            `json:"unassigned"`
	DiskFree                *uint64          `json:"disk_free_bytes"`
	EvictionIntervalSeconds int64            `json:"eviction_interval_seconds"`
	EvictionTarget          int64            `json:"eviction_target_bytes"`
	Cleanup                 Cleanup          `json:"cleanup"`
}

// Cleanup tracks eviction runs since the broker opened the cache.
type Cleanup struct {
	LastRun        *time.Time `json:"last_run"`
	LastEviction   *time.Time `json:"last_eviction"`
	Failures       uint64     `json:"failures"`
	EvictedActions int64      `json:"evicted_actions"`
	EvictedOutputs int64      `json:"evicted_outputs"`
	ReclaimedBytes int64      `json:"reclaimed_bytes"`
	RemovedTemp    int64      `json:"removed_temp"`
}

func evictionTarget(limit int64) int64 {
	whole := limit / percentDenominator * evictLowWaterPercent

	return whole + (limit%percentDenominator)*evictLowWaterPercent/percentDenominator
}

func newLedger() *ledger {
	book := new(ledger)
	book.usage.ByKind = make(map[string]Usage)
	book.usage.Repositories = make(map[string]Usage)

	return book
}

func markOwner(path, repo string) error {
	if err := xattr.Set(path, ownerAttribute, []byte(repo)); err != nil {
		slog.Error("cas owner write failed", "err", err)

		return fmt.Errorf("record cache owner: %w", err)
	}

	return nil
}

func owner(path string) (string, error) {
	data, err := xattr.LGet(path, ownerAttribute)
	if errors.Is(err, xattr.ENOATTR) {
		return "", nil
	}

	if err != nil {
		slog.Error("cas owner read failed", "err", err)

		return "", fmt.Errorf("read cache owner: %w", err)
	}

	return string(data), nil
}

// ConfigureStorage counts the existing files before accepting requests.
//
// Files from older releases count toward the shared limit only.
//
// Example:
//
//	if err := store.ConfigureStorage(maxBytes, interval, quotas); err != nil {
//		return err
//	}
func (s *Store) ConfigureStorage(
	limit int64,
	interval time.Duration,
	quotas map[string]int64,
) error {
	book := newLedger()
	if limit > 0 {
		book.usage.Total.Limit = limit
		book.usage.EvictionTarget = evictionTarget(limit)
	}

	if interval <= 0 {
		interval = DefaultEvictionInterval
	}

	book.usage.EvictionIntervalSeconds = int64(interval / time.Second)

	for repo, capBytes := range quotas {
		var u Usage
		u.Limit = capBytes
		book.usage.Repositories[repo] = u
	}

	for _, dir := range []string{s.blobsDir, s.objectsDir, s.kvDir} {
		var empty Usage
		book.usage.ByKind[filepath.Base(dir)] = empty
		err := filepath.WalkDir(
			dir,
			func(path string, entry fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}

				if !entry.Type().IsRegular() {
					return nil
				}

				info, err := entry.Info()
				if err != nil {
					return fmt.Errorf("read entry size: %w", err)
				}

				repo, err := owner(path)
				if err != nil {
					return err
				}

				book.adjust(path, repo, 1, info.Size())

				return nil
			},
		)
		if err != nil {
			slog.Error("cas storage scan failed", "err", err)

			return fmt.Errorf("count stored cache entries: %w", err)
		}
	}

	s.ledger = book

	return nil
}

func (u Usage) adjusted(count, size int64) Usage {
	u.Entries += count
	u.Bytes += size

	return u
}

func (book *ledger) adjust(path, repo string, count, size int64) {
	kind := filepath.Base(filepath.Dir(filepath.Dir(path)))
	book.usage.Total = book.usage.Total.adjusted(count, size)
	book.usage.ByKind[kind] = book.usage.ByKind[kind].adjusted(count, size)
	if repo == "" {
		book.usage.Unassigned = book.usage.Unassigned.adjusted(count, size)

		return
	}

	book.usage.Repositories[repo] = book.usage.Repositories[repo].adjusted(count, size)
}

func (s *Store) publish(item *upload, path string, data []byte) error {
	if s.existsAndTouch(path) {
		item.duplicate = true

		return nil
	}

	return s.writeFileAtomic(path, data, item)
}

func (s *Store) removeEntry(path string) (bool, error) {
	book := s.ledger
	book.mu.Lock()
	defer book.mu.Unlock()
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		slog.Error("cas eviction stat failed", "err", err)

		return false, fmt.Errorf("inspect cache entry: %w", err)
	}

	repo, err := owner(path)
	if err != nil {
		return false, err
	}

	if err := os.Remove(path); err != nil {
		return false, fmt.Errorf("remove cache entry: %w", err)
	}

	book.adjust(path, repo, -1, -info.Size())

	return true, nil
}

func (s *Store) dropCorrupt(path string) {
	if _, err := s.removeEntry(path); err != nil {
		slog.Warn("cas corrupt entry cleanup failed", "err", err)
	}
}

func (s *Store) recordPrune(result PruneResult, err error) {
	s.ledger.mu.Lock()
	defer s.ledger.mu.Unlock()
	cleanup := &s.ledger.usage.Cleanup
	now := s.now().UTC()
	cleanup.LastRun = &now
	if err != nil {
		cleanup.Failures++
	}

	if result.EvictedCAS+result.EvictedKV > 0 {
		cleanup.LastEviction = &now
	}

	cleanup.EvictedActions += int64(result.EvictedKV)
	cleanup.EvictedOutputs += int64(result.EvictedCAS)
	cleanup.RemovedTemp += int64(result.RemovedTemp)
	cleanup.ReclaimedBytes += result.BytesBefore - result.BytesAfter
}

func (u Usage) available() Usage {
	if u.Limit > 0 {
		remaining := max(0, u.Limit-u.Bytes)
		u.Remaining = &remaining
	}

	return u
}

func (s *Store) storage(ctx context.Context) Storage {
	s.ledger.mu.Lock()
	snapshot := s.ledger.usage
	snapshot.ByKind = maps.Clone(snapshot.ByKind)
	snapshot.Repositories = maps.Clone(snapshot.Repositories)
	s.ledger.mu.Unlock()

	snapshot.Total = snapshot.Total.available()
	for key, u := range snapshot.Repositories {
		snapshot.Repositories[key] = u.available()
	}

	usage, err := disk.UsageWithContext(ctx, s.rootDir)
	if err != nil {
		slog.Warn("cas disk usage failed", "err", err)
	} else {
		snapshot.DiskFree = &usage.Free
	}

	return snapshot
}
