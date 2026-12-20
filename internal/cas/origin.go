package cas

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"goodkind.io/gha-mac-broker/internal/clock"
)

const (
	observationLifetime = 2 * time.Hour
	maxObservedKeys     = 65536
	maxLocalReport      = 8 << 20
	keyLength           = 65
)

type hitSource uint8

const (
	localHit hitSource = iota
	remoteHit
	fallbackHit
	uncertainHit
)

type observation struct {
	mu sync.Mutex

	active     string
	concurrent map[string]time.Time
	origins    map[string]hitSource
}

type compilerReport struct {
	Hits    int64    `json:"compiler_hits"`
	Misses  int64    `json:"compiler_misses"`
	Session string   `json:"session"`
	Keys    []string `json:"keys"`
}

// Overlapping builds on one repository socket cannot claim each other's hits.
func (o *observation) begin(writer http.ResponseWriter, _ *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	session := rand.Text()
	now := clock.System().Now()
	if o.concurrent == nil {
		o.concurrent = make(map[string]time.Time)
	}

	// A killed compiler driver cannot submit a final report.
	for key, expiry := range o.concurrent {
		if !now.Before(expiry) {
			delete(o.concurrent, key)
		}
	}

	if len(o.concurrent) > 0 {
		o.active = ""
		o.origins = nil
	} else {
		o.active = session
		o.origins = make(map[string]hitSource)
	}

	if len(o.concurrent) >= maxScopes {
		http.Error(writer, "too many observations", http.StatusTooManyRequests)

		return
	}

	o.concurrent[session] = now.Add(observationLifetime)
	slog.Debug("cas observation started", "concurrent", len(o.concurrent))
	_, _ = fmt.Fprint(writer, session)
}

func (o *observation) record(key []byte, source hitSource) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.active == "" {
		return
	}

	if len(key) != keyLength || key[0] != 0 || len(o.origins) >= maxObservedKeys {
		o.active = ""
		o.origins = nil

		return
	}

	encoded := "0~" + base64.URLEncoding.EncodeToString(key[1:])
	if _, seen := o.origins[encoded]; seen {
		source = uncertainHit
	}

	o.origins[encoded] = source
}

func (o *observation) classify(sample compilerReport) Report {
	o.mu.Lock()
	defer o.mu.Unlock()
	var result Report
	result.CompilerHits = sample.Hits
	result.CompilerMisses = sample.Misses
	result.UnknownHits = sample.Hits
	delete(o.concurrent, sample.Session)
	if o.active == "" || o.active != sample.Session {
		return result
	}

	for _, key := range sample.Keys {
		if len(key) != 90 || key[:2] != "0~" {
			continue
		}

		switch o.origins[key] {
		case localHit:
			result.LocalHits++
		case remoteHit:
			result.RemoteHits++
		case fallbackHit:
			result.FallbackReplays++
		case uncertainHit:
			continue
		}

		o.origins[key] = uncertainHit
		result.UnknownHits--
	}

	o.active = ""
	o.origins = nil

	return result
}
