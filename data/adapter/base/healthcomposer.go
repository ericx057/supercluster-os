package base

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const defaultLatencyAlpha = 0.2

// latencyEWMA averages latency in milliseconds.
type latencyEWMA struct {
	mu    sync.Mutex
	value float64
	alpha float64
	seen  bool
}

func newLatencyEWMA(alpha float64) *latencyEWMA {
	if alpha <= 0 || alpha > 1 {
		alpha = defaultLatencyAlpha
	}
	return &latencyEWMA{alpha: alpha}
}

func (e *latencyEWMA) observe(d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.seen {
		e.value = ms
		e.seen = true
		return
	}
	e.value = e.alpha*ms + (1-e.alpha)*e.value
}

func (e *latencyEWMA) snapshot() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.value
}

type healthState struct {
	lastSuccessUnix atomic.Int64
	connPoolMax     int
	latency         *latencyEWMA

	mu     sync.RWMutex
	detail map[string]string
}

func newHealthState(connPoolMax int) *healthState {
	return &healthState{
		connPoolMax: connPoolMax,
		latency:     newLatencyEWMA(defaultLatencyAlpha),
	}
}

func (h *healthState) recordSuccess(at time.Time) {
	h.lastSuccessUnix.Store(at.Unix())
}

func (h *healthState) setDetail(d map[string]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if d == nil {
		h.detail = nil
		return
	}
	out := make(map[string]string, len(d))
	for k, v := range d {
		out[k] = v
	}
	h.detail = out
}

func (h *healthState) snapshot(used int, breaker breakerState, poisoned []string) core.Health {
	h.mu.RLock()
	var detailCopy map[string]string
	if len(h.detail) > 0 || len(poisoned) > 0 {
		detailCopy = make(map[string]string, len(h.detail)+1)
		for k, v := range h.detail {
			detailCopy[k] = v
		}
	}
	h.mu.RUnlock()
	if len(poisoned) > 0 {
		if detailCopy == nil {
			detailCopy = make(map[string]string, 1)
		}
		detailCopy["poisoned_connection"] = joinSorted(poisoned)
	}

	circuit := mapBreakerToCircuit(breaker)
	status := classify(used, h.connPoolMax, circuit)

	return core.Health{
		Status:          status,
		LatencyMs:       h.latency.snapshot(),
		ConnPoolUsed:    used,
		ConnPoolMax:     h.connPoolMax,
		CircuitState:    circuit,
		LastSuccessUnix: h.lastSuccessUnix.Load(),
		Detail:          detailCopy,
	}
}

func joinSorted(in []string) string {
	if len(in) == 0 {
		return ""
	}
	out := in[0]
	for _, s := range in[1:] {
		out += "," + s
	}
	return out
}

func mapBreakerToCircuit(s breakerState) core.CircuitState {
	switch s {
	case stateOpen:
		return core.CircuitOpen
	case stateHalfOpen:
		return core.CircuitHalfOpen
	case stateClosed:
		return core.CircuitClosed
	}
	return core.CircuitUnspecified
}

func classify(used, max int, cs core.CircuitState) core.HealthStatus {
	if cs == core.CircuitOpen {
		return core.HealthUnhealthy
	}
	if cs == core.CircuitHalfOpen {
		return core.HealthDegraded
	}
	if max > 0 {
		ratio := float64(used) / float64(max)
		if ratio >= 0.9 {
			return core.HealthDegraded
		}
	}
	return core.HealthHealthy
}
