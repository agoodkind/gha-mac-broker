package cas

import (
	"sync"
	"time"
)

// Metrics counts requests across both broker listeners since the store opened.
type Metrics struct {
	Since   time.Time  `json:"since"`
	Actions Operations `json:"actions"`
	Blobs   Operations `json:"blobs"`
	Objects Operations `json:"objects"`
}

// Operations counts successful writes even when the store already has the data.
// HitRate excludes errors and stays null until the first hit or miss.
type Operations struct {
	Hits         uint64   `json:"hits"`
	Misses       uint64   `json:"misses"`
	HitRate      *float64 `json:"hit_rate"`
	ReadErrors   uint64   `json:"read_errors"`
	Writes       uint64   `json:"writes"`
	WriteErrors  uint64   `json:"write_errors"`
	ReadBytes    int64    `json:"read_bytes"`
	WrittenBytes int64    `json:"written_bytes"`
}

type counters struct {
	mu     sync.Mutex
	totals Operations
}

func (c *counters) read(found bool, size int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err != nil:
		c.totals.ReadErrors++
	case found:
		c.totals.Hits++
		c.totals.ReadBytes += int64(size)
	default:
		c.totals.Misses++
	}
}

func (c *counters) write(size int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.totals.WriteErrors++

		return
	}

	c.totals.Writes++
	c.totals.WrittenBytes += int64(size)
}

func (c *counters) snapshot() Operations {
	c.mu.Lock()
	result := c.totals
	c.mu.Unlock()
	if lookups := result.Hits + result.Misses; lookups > 0 {
		rate := float64(result.Hits) / float64(lookups)
		result.HitRate = &rate
	}

	return result
}

// Metrics reports completed cache operations.
//
// An action hit can still require a compile if the client cannot retrieve
// one of the output blobs.
//
// Example:
//
//	stats := store.Metrics()
//	fmt.Println(stats.Actions.Hits, stats.Blobs.Misses)
func (s *Store) Metrics() Metrics {
	return Metrics{
		Since:   s.started,
		Actions: s.actions.snapshot(),
		Blobs:   s.blobs.snapshot(),
		Objects: s.objects.snapshot(),
	}
}
