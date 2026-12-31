package server

import (
	"crypto/subtle"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"goodkind.io/gha-mac-broker/internal/config"
	"goodkind.io/gha-mac-broker/internal/runnerpool"
)

// slotReservationTTL bounds how long an authenticated /capacity probe reserves
// one idle pool slot while GitHub schedules the workflow job.
const slotReservationTTL = 60 * time.Second

type slotReservationKey struct {
	repo  string
	runID int64
}

func parseRunID(raw string) int64 {
	if raw == "" {
		return 0
	}

	runID, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || runID <= 0 {
		return 0
	}

	return runID
}

func (s *Server) hasValidCapacityAuth(r *http.Request) bool {
	scheme, token, found := strings.Cut(r.Header.Get("Authorization"), " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return false
	}

	provided := []byte(token)

	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.capacityToken) > 0 && subtle.ConstantTimeCompare(provided, s.capacityToken) == 1 {
		return true
	}

	for _, value := range s.casTokens {
		if len(value) > 0 && subtle.ConstantTimeCompare(provided, value) == 1 {
			return true
		}
	}

	return false
}

func (s *Server) checkAndReserveCapacity(
	snapshot runnerpool.Snapshot,
	poolReady bool,
	repo string,
	runID int64,
	authenticated bool,
) bool {
	key := slotReservationKey{repo: repo, runID: runID}
	canReserve := authenticated && repo != "" && runID > 0

	if !poolReady {
		if canReserve {
			s.releaseReservation(repo, runID)
		}

		return false
	}

	idleNet := snapshot.Idle - snapshot.Queued
	if idleNet <= 0 {
		idleNet = 1
	}

	now := s.currentTime()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.pruneExpiredReservationsLocked(now)

	if canReserve {
		available := s.reserveCapacityLocked(key, idleNet, now)
		if available {
			s.pool.PrepareRunner(repo, runID, s.reservations[key])
		}

		return available
	}

	return idleNet > len(s.reservations)
}

func (s *Server) reserveCapacityLocked(
	key slotReservationKey,
	idleNet int,
	now time.Time,
) bool {
	if _, exists := s.reservations[key]; exists {
		if idleNet > len(s.reservations)-1 {
			s.reservations[key] = now.Add(slotReservationTTL)

			return true
		}

		delete(s.reservations, key)

		return false
	}

	if idleNet <= len(s.reservations) {
		return false
	}

	if s.reservations == nil {
		s.reservations = make(map[slotReservationKey]time.Time)
	}

	s.reservations[key] = now.Add(slotReservationTTL)
	slog.Debug(
		"capacity reservation acquired",
		"repo",
		key.repo,
		"run_id",
		key.runID,
		"active_reservations",
		len(s.reservations),
	)

	return true
}

func (s *Server) releaseReservationIfPoolJob(
	cfg *config.Config,
	repo string,
	job webhookJobField,
) {
	if hasLabel(cfg, job.Labels) {
		s.releaseReservation(repo, job.RunID)
	}
}

func (s *Server) releaseReservation(repo string, runID int64) {
	if repo == "" || runID <= 0 {
		return
	}

	key := slotReservationKey{repo: repo, runID: runID}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.reservations[key]; !exists {
		return
	}

	delete(s.reservations, key)
	slog.Debug(
		"capacity reservation released",
		"repo",
		repo,
		"run_id",
		runID,
		"active_reservations",
		len(s.reservations),
	)
}

func (s *Server) pruneExpiredReservationsLocked(now time.Time) {
	for key, expiresAt := range s.reservations {
		if !expiresAt.After(now) {
			delete(s.reservations, key)
		}
	}
}
