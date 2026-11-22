package base

import (
	"sort"
	"sync"
)

type ErrorClass int

const (
	// ErrorClassUnspecified is ignored by the detector.
	ErrorClassUnspecified ErrorClass = iota
	// ErrorClassConnection: network reset, dial failure, EOF, TLS handshake failure.
	ErrorClassConnection
	// ErrorClassPermission: expired auth, credential rotation races, IAM denial.
	ErrorClassPermission
	// ErrorClassProtocol: transaction-state corruption, mid-stream framing errors.
	ErrorClassProtocol
	// ErrorClassTransient: retryable conditions that do not suggest poisoning.
	ErrorClassTransient
)

type PoisonOption func(*poisonOptions)

type poisonOptions struct {
	evictor Evictor
}

// WithEvictor(nil) keeps the default no-op Evictor.
func WithEvictor(e Evictor) PoisonOption {
	return func(o *poisonOptions) {
		if e != nil {
			o.evictor = e
		}
	}
}

type streak struct {
	class ErrorClass
	count int
}

type PoisonDetector struct {
	mu        sync.Mutex
	threshold int
	evictor   Evictor

	streaks  map[string]streak
	poisoned map[string]struct{}
}

// NewPoisonDetector: a non-positive threshold falls back to defaultPoisonThreshold.
func NewPoisonDetector(threshold int, opts ...PoisonOption) *PoisonDetector {
	if threshold <= 0 {
		threshold = defaultPoisonThreshold
	}
	o := poisonOptions{evictor: noopEvictor{}}
	for _, opt := range opts {
		opt(&o)
	}
	return &PoisonDetector{
		threshold: threshold,
		evictor:   o.evictor,
		streaks:   make(map[string]streak),
		poisoned:  make(map[string]struct{}),
	}
}

// Record: switching class resets the streak; transient classes never poison.
func (d *PoisonDetector) Record(connID string, class ErrorClass) {
	if class == ErrorClassUnspecified {
		return
	}
	d.mu.Lock()
	cur := d.streaks[connID]
	if cur.class == class {
		cur.count++
	} else {
		cur.class = class
		cur.count = 1
	}
	d.streaks[connID] = cur
	tripped := class != ErrorClassTransient && cur.count >= d.threshold
	var fire bool
	if tripped {
		if _, already := d.poisoned[connID]; !already {
			d.poisoned[connID] = struct{}{}
			fire = true
		}
	}
	d.mu.Unlock()
	// Fire outside the lock: an Evictor that calls back into the detector would deadlock.
	if fire {
		d.evictor.Evict(connID)
	}
}

// RecordSuccess does not clear the poisoned flag; that stays until the pool replaces the connection.
func (d *PoisonDetector) RecordSuccess(connID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.streaks, connID)
}

func (d *PoisonDetector) IsPoisoned(connID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.poisoned[connID]
	return ok
}

func (d *PoisonDetector) Poisoned() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.poisoned) == 0 {
		return nil
	}
	out := make([]string, 0, len(d.poisoned))
	for id := range d.poisoned {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}
