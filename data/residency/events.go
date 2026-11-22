package residency

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// So a dashboard never special-cases the zero ViolationKind.
const kindAllowed = "ALLOWED"

type ResidencyDecisionEvent struct {
	EventID  string `json:"event_id"`
	TenantID string `json:"tenant_id"`
	Allowed  bool   `json:"allowed"`
	// Allow decisions carry "ALLOWED".
	Kind   string `json:"kind"`
	Reason string `json:"reason"`
	// Source region for registration, target for connect, request region for requests,
	// replica region for key replication.
	Region         string    `json:"region"`
	RedirectRegion string    `json:"redirect_region,omitempty"`
	Timestamp      time.Time `json:"timestamp"`
}

// Allow decisions force Kind to "ALLOWED".
func NewResidencyDecisionEvent(eventID string, d Decision, ts time.Time) ResidencyDecisionEvent {
	ev := ResidencyDecisionEvent{
		EventID:   eventID,
		TenantID:  d.Tenant,
		Allowed:   d.Allowed,
		Reason:    d.Reason,
		Region:    d.Region.String(),
		Timestamp: ts,
	}
	if d.Allowed {
		ev.Kind = kindAllowed
	} else {
		ev.Kind = d.Kind.String()
	}
	if !d.Hint.IsZero() {
		ev.RedirectRegion = d.Hint.Region.String()
	}
	return ev
}

// Error messages name the field but never echo a value.
func (e ResidencyDecisionEvent) Validate() error {
	if strings.TrimSpace(e.EventID) == "" {
		return core.New(core.INVALID_QUERY, "residency decision event: event_id is required")
	}
	if strings.TrimSpace(e.TenantID) == "" {
		return core.New(core.INVALID_QUERY, "residency decision event: tenant_id is required")
	}
	if strings.TrimSpace(e.Region) == "" {
		return core.New(core.INVALID_QUERY, "residency decision event: region is required")
	}
	if strings.TrimSpace(e.Kind) == "" {
		return core.New(core.INVALID_QUERY, "residency decision event: kind is required")
	}
	if e.Timestamp.IsZero() {
		return core.New(core.INVALID_QUERY, "residency decision event: timestamp is required")
	}
	return nil
}

// Raw key material must never reach this struct.
type KeyReplicatedEvent struct {
	EventID      string `json:"event_id"`
	TenantID     string `json:"tenant_id"`
	KeyID        string `json:"key_id"`
	SourceRegion string `json:"source_region"`
	// Must be in AllowedRegions at emit time.
	TargetRegion string    `json:"target_region"`
	Timestamp    time.Time `json:"timestamp"`
}

// A same-region replica is rejected: it is a no-op that would poison the audit chain.
func (e KeyReplicatedEvent) Validate() error {
	if strings.TrimSpace(e.EventID) == "" {
		return core.New(core.INVALID_QUERY, "key replicated event: event_id is required")
	}
	if strings.TrimSpace(e.TenantID) == "" {
		return core.New(core.INVALID_QUERY, "key replicated event: tenant_id is required")
	}
	if strings.TrimSpace(e.KeyID) == "" {
		return core.New(core.INVALID_QUERY, "key replicated event: key_id is required")
	}
	if strings.TrimSpace(e.SourceRegion) == "" {
		return core.New(core.INVALID_QUERY, "key replicated event: source_region is required")
	}
	if strings.TrimSpace(e.TargetRegion) == "" {
		return core.New(core.INVALID_QUERY, "key replicated event: target_region is required")
	}
	if e.Timestamp.IsZero() {
		return core.New(core.INVALID_QUERY, "key replicated event: timestamp is required")
	}
	if e.SourceRegion == e.TargetRegion {
		return core.New(core.INVALID_QUERY, "key replicated event: source_region equals target_region")
	}
	return nil
}

// Implementations must Validate before any side effect and record nothing on failure.
type Sink interface {
	OnDecision(ctx context.Context, ev ResidencyDecisionEvent) error
	OnKeyReplicated(ctx context.Context, ev KeyReplicatedEvent) error
}

type FakeSink struct {
	mu           sync.Mutex
	decisions    []ResidencyDecisionEvent
	replications []KeyReplicatedEvent
}

func NewFakeSink() *FakeSink { return &FakeSink{} }

var _ Sink = (*FakeSink)(nil)

func (f *FakeSink) OnDecision(ctx context.Context, ev ResidencyDecisionEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	f.mu.Lock()
	f.decisions = append(f.decisions, ev)
	f.mu.Unlock()
	return nil
}

func (f *FakeSink) OnKeyReplicated(ctx context.Context, ev KeyReplicatedEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	f.mu.Lock()
	f.replications = append(f.replications, ev)
	f.mu.Unlock()
	return nil
}

func (f *FakeSink) Decisions() []ResidencyDecisionEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ResidencyDecisionEvent, len(f.decisions))
	copy(out, f.decisions)
	return out
}

func (f *FakeSink) Replications() []KeyReplicatedEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]KeyReplicatedEvent, len(f.replications))
	copy(out, f.replications)
	return out
}

func (f *FakeSink) Reset() {
	f.mu.Lock()
	f.decisions = nil
	f.replications = nil
	f.mu.Unlock()
}
