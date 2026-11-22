package base

import (
	"sync"
	"time"
)

type breakerState int

const (
	stateClosed breakerState = iota
	stateOpen
	stateHalfOpen
)

type breakerConfig struct {
	threshold int
	cooldown  time.Duration
}

type circuitBreaker struct {
	mu            sync.Mutex
	state         breakerState
	failures      int
	openedAt      time.Time
	probeInFlight bool
	cfg           breakerConfig
	now           func() time.Time
}

func newCircuitBreaker(cfg breakerConfig) *circuitBreaker {
	if cfg.threshold <= 0 {
		cfg.threshold = defaultBreakerThreshold
	}
	if cfg.cooldown <= 0 {
		cfg.cooldown = defaultBreakerCooldown
	}
	return &circuitBreaker{state: stateClosed, cfg: cfg, now: time.Now}
}

// allow's isProbe caller must report the outcome exactly once via recordSuccess/recordFailure.
func (b *circuitBreaker) allow() (allowed bool, isProbe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case stateClosed:
		return true, false
	case stateOpen:
		if b.now().Sub(b.openedAt) < b.cfg.cooldown {
			return false, false
		}
		b.state = stateHalfOpen
		b.probeInFlight = true
		return true, true
	case stateHalfOpen:
		if b.probeInFlight {
			return false, false
		}
		b.probeInFlight = true
		return true, true
	}
	return false, false
}

func (b *circuitBreaker) recordSuccess(isProbe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case stateClosed:
		b.failures = 0
	case stateHalfOpen:
		b.state = stateClosed
		b.failures = 0
		b.probeInFlight = false
	case stateOpen:
		if isProbe {
			b.state = stateClosed
			b.failures = 0
			b.probeInFlight = false
		}
	}
}

func (b *circuitBreaker) recordFailure(isProbe bool, counts bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !counts {
		// In HALF_OPEN, even a non-counted failure should release
		// the probe slot so the next attempt is permitted.
		if b.state == stateHalfOpen && isProbe {
			b.probeInFlight = false
		}
		return
	}
	switch b.state {
	case stateClosed:
		b.failures++
		if b.failures >= b.cfg.threshold {
			b.state = stateOpen
			b.openedAt = b.now()
		}
	case stateHalfOpen:
		b.state = stateOpen
		b.openedAt = b.now()
		b.probeInFlight = false
	case stateOpen:
	}
}

func (b *circuitBreaker) snapshot() (state breakerState) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Advance through cooldown on read so dashboards see the half-open window.
	if b.state == stateOpen && b.now().Sub(b.openedAt) >= b.cfg.cooldown && !b.probeInFlight {
		return stateHalfOpen
	}
	return b.state
}
