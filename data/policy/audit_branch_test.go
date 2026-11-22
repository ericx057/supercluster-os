package policy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAuditBranch_NewAuditor_NilClock_UsesWallClock(t *testing.T) {
	a := NewAuditor(nil, nil, nil, nil, nil)
	if a == nil {
		t.Fatalf("NewAuditor returned nil")
	}
	if a.clock == nil {
		t.Fatalf("clock must be non-nil after fallback")
	}
}

func TestAuditBranch_OnDecision_NilSink_NoOp(t *testing.T) {
	a := NewAuditor(nil, nil, nil, nil, NewFakeClock(time.Now()))
	err := a.OnDecision(context.Background(), Decision{Outcome: OutcomeAllow}, defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("OnDecision with nil sink must return nil, got %v", err)
	}
}

func TestAuditBranch_OnBundleSwap_NilSink_NoOp(t *testing.T) {
	a := NewAuditor(nil, nil, nil, nil, NewFakeClock(time.Now()))
	if err := a.OnBundleSwap(context.Background(), auditTestBundle(t, "acme", "finance_agent", "v1")); err != nil {
		t.Fatalf("OnBundleSwap with nil sink must return nil, got %v", err)
	}
}

func TestAuditBranch_OnBundleSwap_NilBundle_Errors(t *testing.T) {
	applied := &captureApplied{}
	a := NewAuditor(nil, applied, nil, nil, NewFakeClock(time.Now()))
	if err := a.OnBundleSwap(context.Background(), nil); err == nil {
		t.Fatalf("OnBundleSwap with nil bundle must error")
	}
}

func TestAuditBranch_OnBundleSwap_SinkError_PropagatesAndCounts(t *testing.T) {
	boom := errors.New("applied sink down")
	applied := &errorAppliedSink{err: boom}
	counter := &auditFailCounter{}
	a := NewAuditor(nil, applied, nil, counter, NewFakeClock(time.Now()))
	err := a.OnBundleSwap(context.Background(), auditTestBundle(t, "acme", "finance_agent", "v1"))
	if err == nil {
		t.Fatalf("OnBundleSwap must propagate sink error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want wrapped %v", err, boom)
	}
	if got := counter.n.Load(); got != 1 {
		t.Fatalf("counter = %d, want 1", got)
	}
}

func TestAuditBranch_OnPublish_NilSink_NoOp(t *testing.T) {
	a := NewAuditor(nil, nil, nil, nil, NewFakeClock(time.Now()))
	if err := a.OnPublish(context.Background(), auditTestBundle(t, "acme", "finance_agent", "v1"), "alice@op"); err != nil {
		t.Fatalf("OnPublish with nil sink must return nil, got %v", err)
	}
}

func TestAuditBranch_OnPublish_NilBundle_Errors(t *testing.T) {
	published := &capturePublished{}
	a := NewAuditor(nil, nil, published, nil, NewFakeClock(time.Now()))
	if err := a.OnPublish(context.Background(), nil, "alice@op"); err == nil {
		t.Fatalf("OnPublish with nil bundle must error")
	}
}

func TestAuditBranch_OnPublish_SinkError_PropagatesAndCounts(t *testing.T) {
	boom := errors.New("published sink down")
	published := &errorPublishedSink{err: boom}
	counter := &auditFailCounter{}
	a := NewAuditor(nil, nil, published, counter, NewFakeClock(time.Now()))
	err := a.OnPublish(context.Background(), auditTestBundle(t, "acme", "finance_agent", "v1"), "alice@op")
	if err == nil {
		t.Fatalf("OnPublish must propagate sink error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want wrapped %v", err, boom)
	}
	if got := counter.n.Load(); got != 1 {
		t.Fatalf("counter = %d, want 1", got)
	}
}

func TestAuditBranch_OnPublish_ZeroPublishedAt_UsesClock(t *testing.T) {
	published := &capturePublished{}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	a := NewAuditor(nil, nil, published, nil, clk)
	b := auditTestBundle(t, "acme", "finance_agent", "v1")
	b.PublishedAt = time.Time{}
	if err := a.OnPublish(context.Background(), b, "alice@op"); err != nil {
		t.Fatalf("OnPublish: %v", err)
	}
	evs := published.snapshot()
	if len(evs) != 1 {
		t.Fatalf("published got %d events, want 1", len(evs))
	}
	if !evs[0].PublishedAt.Equal(clk.Now().UTC()) {
		t.Fatalf("PublishedAt = %v, want %v", evs[0].PublishedAt, clk.Now().UTC())
	}
}

func TestAuditBranch_OnDecision_SuccessDoesNotIncrementCounter(t *testing.T) {
	counter := &auditFailCounter{}
	a := NewAuditor(&captureSink{}, nil, nil, counter, NewFakeClock(time.Now()))
	if err := a.OnDecision(context.Background(), Decision{Outcome: OutcomeAllow}, defaultOp(), defaultCaller()); err != nil {
		t.Fatalf("OnDecision: %v", err)
	}
	if got := counter.n.Load(); got != 0 {
		t.Fatalf("counter = %d, want 0 (success path)", got)
	}
}

type errorAppliedSink struct{ err error }

func (e *errorAppliedSink) Emit(_ context.Context, _ PolicyAppliedEvent) error { return e.err }

type errorPublishedSink struct{ err error }

func (e *errorPublishedSink) Emit(_ context.Context, _ PolicyPublishedEvent) error { return e.err }
