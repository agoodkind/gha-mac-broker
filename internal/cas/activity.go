package cas

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// ReportPath accepts compiler totals from the local proxy.
	ReportPath = "/cas/reports/"
	// ClientHeader identifies the credential that the broker verified.
	ClientHeader   = "X-Cas-Client"
	repoHeader     = "X-Cas-Repository"
	machineHeader  = "X-Cas-Machine"
	runnerHeader   = "X-Cas-Runner"
	maxClients     = 1024
	maxReportBytes = 4096
	maxSample      = 10000000
)

var repositoryPattern = regexp.MustCompile(`^[a-z0-9_.-]{1,100}/[a-z0-9_.-]{1,100}$`)

// Identity groups requests by credential, host, runner and repository.
type Identity struct {
	Client     string `json:"client"`
	Machine    string `json:"machine"`
	Runner     string `json:"runner,omitempty"`
	Repository string `json:"repository"`
}

// Report counts compiler decisions and uses of the proxy fallback store.
type Report struct {
	LocalHits       int64 `json:"compiler_local_hits"`
	RemoteHits      int64 `json:"compiler_remote_hits"`
	FallbackReplays int64 `json:"compiler_fallback_hits"`
	UnknownHits     int64 `json:"compiler_unknown_hits"`
	CompilerHits    int64 `json:"compiler_hits"`
	CompilerMisses  int64 `json:"compiler_misses"`
	FallbackHits    int64 `json:"fallback_hits"`
	FallbackMisses  int64 `json:"fallback_misses"`
	FallbackWrites  int64 `json:"fallback_writes"`
	FallbackErrors  int64 `json:"fallback_errors"`
}

// ClientMetrics reports the activity of one cache client.
type ClientMetrics struct {
	Identity
	Report

	CompilerHitRate *float64   `json:"compiler_hit_rate"`
	LastActivity    time.Time  `json:"last_activity"`
	Actions         Operations `json:"actions"`
	Blobs           Operations `json:"blobs"`
	Objects         Operations `json:"objects"`
}

type identityKey struct{}

func withIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		identity := Identity{
			Client:     request.Header.Get(ClientHeader),
			Machine:    request.Header.Get(machineHeader),
			Runner:     request.Header.Get(runnerHeader),
			Repository: strings.ToLower(request.Header.Get(repoHeader)),
		}
		if (identity.Repository != "" && !repositoryPattern.MatchString(identity.Repository)) ||
			len(identity.Runner) > 128 ||
			len(identity.Machine) > 255 {
			http.Error(writer, "invalid cache client", http.StatusBadRequest)

			return
		}

		next.ServeHTTP(
			writer,
			request.WithContext(context.WithValue(request.Context(), identityKey{}, identity)),
		)
	})
}

type clientStats struct {
	identity Identity
	last     time.Time
	actions  counters
	objects  counters
	blobs    counters
	report   Report
}

type clients struct {
	mu      sync.Mutex
	records map[Identity]*clientStats
}

func (s *Store) client(ctx context.Context) *clientStats {
	identity, _ := ctx.Value(identityKey{}).(Identity)
	registry := s.clients
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.records == nil {
		registry.records = make(map[Identity]*clientStats)
	}

	result := registry.records[identity]
	if result == nil {
		if len(registry.records) >= maxClients {
			registry.dropOldest()
		}

		result = new(clientStats)
		result.identity = identity
		registry.records[identity] = result
	}

	result.last = s.now().UTC()

	return result
}

func (registry *clients) dropOldest() {
	var oldest *clientStats

	for _, item := range registry.records {
		if oldest == nil || item.last.Before(oldest.last) {
			oldest = item
		}
	}

	delete(registry.records, oldest.identity)
}

func (registry *clients) snapshot() []ClientMetrics {
	registry.mu.Lock()
	defer registry.mu.Unlock()

	result := make([]ClientMetrics, 0, len(registry.records))
	for _, item := range registry.records {
		sample := ClientMetrics{
			Identity:        item.identity,
			LastActivity:    item.last,
			Report:          item.report,
			CompilerHitRate: nil,
			Actions:         item.actions.snapshot(),
			Blobs:           item.blobs.snapshot(),
			Objects:         item.objects.snapshot(),
		}
		if total := sample.CompilerHits + sample.CompilerMisses; total > 0 {
			rate := float64(sample.CompilerHits) / float64(total)
			sample.CompilerHitRate = &rate
		}

		result = append(result, sample)
	}

	sort.Slice(
		result,
		func(i, j int) bool { return result[i].LastActivity.After(result[j].LastActivity) },
	)

	return result
}

func (d Report) valid() bool {
	if d.LocalHits < 0 || d.RemoteHits < 0 || d.FallbackReplays < 0 || d.UnknownHits < 0 ||
		d.LocalHits > maxSample || d.RemoteHits > maxSample || d.FallbackReplays > maxSample || d.UnknownHits > maxSample ||
		d.LocalHits+d.RemoteHits+d.FallbackReplays+d.UnknownHits != d.CompilerHits {
		return false
	}

	for _, count := range []int64{
		d.CompilerHits,
		d.CompilerMisses,
		d.FallbackHits,
		d.FallbackMisses,
		d.FallbackWrites,
		d.FallbackErrors,
	} {
		if count < 0 || count > maxSample {
			return false
		}
	}

	return true
}

func (s *Store) report(writer http.ResponseWriter, request *http.Request) {
	var delta Report
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, maxReportBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&delta); err != nil || !delta.valid() {
		http.Error(writer, "invalid cache report", http.StatusBadRequest)

		return
	}

	client := s.client(request.Context())
	s.clients.mu.Lock()
	client.report.LocalHits += delta.LocalHits
	client.report.RemoteHits += delta.RemoteHits
	client.report.FallbackReplays += delta.FallbackReplays
	client.report.UnknownHits += delta.UnknownHits
	client.report.CompilerHits += delta.CompilerHits
	client.report.CompilerMisses += delta.CompilerMisses
	client.report.FallbackHits += delta.FallbackHits
	client.report.FallbackMisses += delta.FallbackMisses
	client.report.FallbackWrites += delta.FallbackWrites
	client.report.FallbackErrors += delta.FallbackErrors
	s.clients.mu.Unlock()
	writer.WriteHeader(http.StatusNoContent)
}
