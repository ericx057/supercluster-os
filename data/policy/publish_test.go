package policy

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type memPublisher struct {
	mu      sync.Mutex
	calls   []memPublisherCall
	failure error
}

type memPublisherCall struct {
	key   string
	value []byte
}

func (m *memPublisher) Put(ctx context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failure != nil {
		return m.failure
	}
	m.calls = append(m.calls, memPublisherCall{key: key, value: append([]byte(nil), value...)})
	return nil
}

func (m *memPublisher) Calls() []memPublisherCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]memPublisherCall, len(m.calls))
	copy(out, m.calls)
	return out
}

type memOutbox struct {
	mu     sync.Mutex
	events []PolicyPublishedEvent
}

func (m *memOutbox) Emit(ctx context.Context, ev PolicyPublishedEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, ev)
	return nil
}

func (m *memOutbox) Events() []PolicyPublishedEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PolicyPublishedEvent, len(m.events))
	copy(out, m.events)
	return out
}

type memApplied struct {
	mu     sync.Mutex
	events []PolicyAppliedEvent
}

func (m *memApplied) Emit(ctx context.Context, ev PolicyAppliedEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, ev)
	return nil
}

func (m *memApplied) Events() []PolicyAppliedEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PolicyAppliedEvent, len(m.events))
	copy(out, m.events)
	return out
}

func newBundleForPublish(t *testing.T, tenant, role, version string) *Bundle {
	t.Helper()
	canon, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	pol := mustParse(t, envelopeFixtureYAML).AssignRuleIDs()
	b := NewBundleFromPolicy(tenant, pol, canon, version)
	b.Role = role
	return b
}

func TestPublish_PathFormat(t *testing.T) {
	pub := &memPublisher{}
	outbox := &memOutbox{}
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")

	if err := PublishBundle(context.Background(), pub, outbox, b, []byte("signed-bytes"), "alice@op"); err != nil {
		t.Fatalf("PublishBundle: %v", err)
	}
	calls := pub.Calls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 publisher call, got %d", len(calls))
	}
	expected := "/policy/data/acme/finance_agent"
	if calls[0].key != expected {
		t.Fatalf("publisher key mismatch: got %q want %q", calls[0].key, expected)
	}
}

func TestPublish_Emits_POLICY_PUBLISHED_Outbox_Row(t *testing.T) {
	pub := &memPublisher{}
	outbox := &memOutbox{}
	b := newBundleForPublish(t, "acme", "finance_agent", "v3")
	b.PublishedAt = time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)

	if err := PublishBundle(context.Background(), pub, outbox, b, []byte("signed-bytes"), "alice@op"); err != nil {
		t.Fatalf("PublishBundle: %v", err)
	}
	evs := outbox.Events()
	if len(evs) != 1 {
		t.Fatalf("expected 1 outbox event, got %d", len(evs))
	}
	ev := evs[0]
	if ev.Tenant != "acme" || ev.Role != "finance_agent" || ev.Version != "v3" || ev.Operator != "alice@op" {
		t.Fatalf("outbox event identity mismatch: %+v", ev)
	}
	if ev.SHA == "" {
		t.Fatal("outbox event SHA is empty")
	}
	if ev.PublishedAt.IsZero() {
		t.Fatal("outbox event PublishedAt is zero")
	}
}

func TestPublish_BundleAuditedWith_SHA(t *testing.T) {
	applied := &memApplied{}
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")

	if err := RecordApplied(context.Background(), applied, b); err != nil {
		t.Fatalf("RecordApplied: %v", err)
	}
	evs := applied.Events()
	if len(evs) != 1 {
		t.Fatalf("expected 1 applied event, got %d", len(evs))
	}
	expectedSHA := hexSHA(b.SHA)
	if evs[0].SHA != expectedSHA {
		t.Fatalf("applied SHA mismatch: got %q want %q", evs[0].SHA, expectedSHA)
	}
	if evs[0].Tenant != "acme" || evs[0].Role != "finance_agent" || evs[0].Version != "v1" {
		t.Fatalf("applied event identity mismatch: %+v", evs[0])
	}
	if evs[0].AppliedAt.IsZero() {
		t.Fatal("applied event AppliedAt is zero")
	}
}

func TestPublish_PublisherError_Surfaces_NoAudit(t *testing.T) {
	boom := errors.New("etcd unavailable")
	pub := &memPublisher{failure: boom}
	outbox := &memOutbox{}
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")

	err := PublishBundle(context.Background(), pub, outbox, b, []byte("signed-bytes"), "alice@op")
	if err == nil {
		t.Fatal("expected error from publisher failure")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("expected wrapped publisher error, got %v", err)
	}
	if len(outbox.Events()) != 0 {
		t.Fatalf("outbox should be empty when publisher fails; got %d events", len(outbox.Events()))
	}
}
