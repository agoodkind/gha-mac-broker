package guestagent

import "time"

// Each RunJob call owns a timer. Repeated phases accumulate across retries.
type startupTimer struct {
	now     func() time.Time
	start   time.Time
	elapsed int64
	phases  map[string]int64
}

func (timer *startupTimer) mark(phase string) {
	if timer == nil {
		return
	}

	elapsed := timer.now().Sub(timer.start).Microseconds()
	timer.phases[phase] += elapsed - timer.elapsed
	timer.elapsed = elapsed
}
