package policy

import (
	"sync"
	"time"
)

const DriftThreshold = 60 * time.Second

const driftSeverityCritical = "critical"

type ReplicaState struct {
	ID         string
	SHA        [32]byte
	ReportedAt time.Time
}

// Severity is always "critical".
type DriftAlert struct {
	Severity   string
	Tenant     string
	Replicas   []ReplicaState
	DetectedAt time.Time
}

// Hooks must not block; each alert fires once until replicas converge.
type DriftAlertHook func(alert DriftAlert)

// DriftMonitor is safe for concurrent use.
type DriftMonitor struct {
	mu            sync.Mutex
	tenant        string
	window        time.Duration
	clock         Clock
	hook          DriftAlertHook
	replicas      map[string]ReplicaState
	divergedSince time.Time
	alerted       bool
}

// hook is optional; a nil clock uses the wall clock.
func NewDriftMonitor(tenant string, clock Clock, hook DriftAlertHook) *DriftMonitor {
	if clock == nil {
		clock = wallClock{}
	}
	return &DriftMonitor{
		tenant:   tenant,
		window:   DriftThreshold,
		clock:    clock,
		hook:     hook,
		replicas: make(map[string]ReplicaState),
	}
}

func (m *DriftMonitor) Observe(replicaID string, sha [32]byte) {
	m.mu.Lock()
	m.replicas[replicaID] = ReplicaState{
		ID:         replicaID,
		SHA:        sha,
		ReportedAt: m.clock.Now(),
	}
	alert, fire := m.reconcileLocked()
	hook := m.hook
	m.mu.Unlock()
	if fire && hook != nil {
		hook(alert)
	}
}

func (m *DriftMonitor) Tick() {
	m.mu.Lock()
	alert, fire := m.reconcileLocked()
	hook := m.hook
	m.mu.Unlock()
	if fire && hook != nil {
		hook(alert)
	}
}

func (m *DriftMonitor) Snapshot() []ReplicaState {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ReplicaState, 0, len(m.replicas))
	for _, s := range m.replicas {
		out = append(out, s)
	}
	return out
}

func (m *DriftMonitor) reconcileLocked() (DriftAlert, bool) {
	if len(m.replicas) < 2 {
		m.divergedSince = time.Time{}
		m.alerted = false
		return DriftAlert{}, false
	}
	if !m.diverged() {
		m.divergedSince = time.Time{}
		m.alerted = false
		return DriftAlert{}, false
	}
	now := m.clock.Now()
	if m.divergedSince.IsZero() {
		m.divergedSince = now
	}
	if now.Sub(m.divergedSince) > m.window && !m.alerted {
		m.alerted = true
		if m.hook != nil {
			return DriftAlert{
				Severity:   driftSeverityCritical,
				Tenant:     m.tenant,
				Replicas:   m.snapshotLocked(),
				DetectedAt: now,
			}, true
		}
	}
	return DriftAlert{}, false
}

// Caller must hold m.mu.
func (m *DriftMonitor) diverged() bool {
	var first [32]byte
	seenFirst := false
	for _, s := range m.replicas {
		if !seenFirst {
			first = s.SHA
			seenFirst = true
			continue
		}
		if s.SHA != first {
			return true
		}
	}
	return false
}

func (m *DriftMonitor) snapshotLocked() []ReplicaState {
	out := make([]ReplicaState, 0, len(m.replicas))
	for _, s := range m.replicas {
		out = append(out, s)
	}
	return out
}
