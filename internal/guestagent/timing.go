package guestagent

import "time"

// Warmup and each job use independent timers. Repeated phases accumulate.
type startupTimer struct {
	now     func() time.Time
	start   time.Time
	elapsed int64
	phases  map[string]int64
}

func newStartupTimer(now func() time.Time) *startupTimer {
	return &startupTimer{now: now, start: now(), elapsed: 0, phases: make(map[string]int64)}
}

func (timer *startupTimer) mark(phase string) {
	if timer == nil {
		return
	}

	elapsed := timer.now().Sub(timer.start).Microseconds()
	timer.phases[phase] += elapsed - timer.elapsed
	timer.elapsed = elapsed
}
