package policy

import (
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type errorSink struct{ err error }

func (e *errorSink) OnDecision(_ context.Context, _ PolicyDecisionEvent) error { return e.err }

type captureApplied struct {
	mu     sync.Mutex
	events []PolicyAppliedEvent
}

func (c *captureApplied) Emit(_ context.Context, ev PolicyAppliedEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	return nil
}

func (c *captureApplied) snapshot() []PolicyAppliedEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]PolicyAppliedEvent, len(c.events))
	copy(out, c.events)
	return out
}

type capturePublished struct {
	mu     sync.Mutex
	events []PolicyPublishedEvent
}

func (c *capturePublished) Emit(_ context.Context, ev PolicyPublishedEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	return nil
}

func (c *capturePublished) snapshot() []PolicyPublishedEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]PolicyPublishedEvent, len(c.events))
	copy(out, c.events)
	return out
}

type auditFailCounter struct{ n atomic.Int64 }

func (a *auditFailCounter) Inc(map[string]string) { a.n.Add(1) }

func auditTestBundle(t *testing.T, tenant, role, version string) *Bundle {
	t.Helper()
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	b := NewBundleFromPolicy(tenant, pol, []byte(allowPolicyYAML), version)
	b.Role = role
	return b
}

func TestAudit_OnAllow_RecordsSHA_OutcomeRuleIDs(t *testing.T) {
	sink := &captureSink{}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	a := NewAuditor(sink, nil, nil, &auditFailCounter{}, clk)

	d := Decision{
		Outcome:       OutcomeAllow,
		RuleIDs:       []RuleID{"rule_finance_agent_bigquery_prod_read_abc"},
		PolicySHA:     hex.EncodeToString([]byte("0123456789abcdef0123456789abcdef")),
		PolicyVersion: "v1",
		DecidedAt:     clk.Now(),
	}
	if err := a.OnDecision(context.Background(), d, defaultOp(), defaultCaller()); err != nil {
		t.Fatalf("OnDecision: %v", err)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("sink got %d events, want 1", len(evs))
	}
	ev := evs[0]
	if ev.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v, want OutcomeAllow", ev.Outcome)
	}
	if ev.PolicySHA == "" {
		t.Fatalf("PolicySHA must be populated for ALLOW")
	}
	if len(ev.RuleIDs) == 0 {
		t.Fatalf("RuleIDs must be non-empty for ALLOW")
	}
}

func TestAudit_OnDeny_RecordsStructuredReason(t *testing.T) {
	sink := &captureSink{}
	a := NewAuditor(sink, nil, nil, &auditFailCounter{}, NewFakeClock(time.Now()))

	d := Decision{
		Outcome:       OutcomeDeny,
		Reason:        ReasonTenantDeny,
		PolicySHA:     "deadbeef",
		PolicyVersion: "v1",
	}
	if err := a.OnDecision(context.Background(), d, defaultOp(), defaultCaller()); err != nil {
		t.Fatalf("OnDecision: %v", err)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("sink got %d events, want 1", len(evs))
	}
	if evs[0].Reason != ReasonTenantDeny {
		t.Fatalf("Reason = %v, want ReasonTenantDeny", evs[0].Reason)
	}
}

func TestAudit_PolicyAppliedEvent_OnSwap(t *testing.T) {
	applied := &captureApplied{}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	a := NewAuditor(nil, applied, nil, &auditFailCounter{}, clk)
	b := auditTestBundle(t, "acme", "finance_agent", "v7")

	if err := a.OnBundleSwap(context.Background(), b); err != nil {
		t.Fatalf("OnBundleSwap: %v", err)
	}
	evs := applied.snapshot()
	if len(evs) != 1 {
		t.Fatalf("applied got %d events, want 1", len(evs))
	}
	ev := evs[0]
	if ev.Tenant != "acme" || ev.Role != "finance_agent" || ev.Version != "v7" {
		t.Fatalf("identity tuple mismatch: %+v", ev)
	}
	if ev.SHA != hexSHA(b.SHA) {
		t.Fatalf("SHA mismatch: got %q want %q", ev.SHA, hexSHA(b.SHA))
	}
	if ev.AppliedAt.IsZero() {
		t.Fatalf("AppliedAt must be populated")
	}
}

func TestAudit_PolicyPublishedEvent_OnPublish(t *testing.T) {
	published := &capturePublished{}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	a := NewAuditor(nil, nil, published, &auditFailCounter{}, clk)
	b := auditTestBundle(t, "acme", "finance_agent", "v9")

	if err := a.OnPublish(context.Background(), b, "alice@op"); err != nil {
		t.Fatalf("OnPublish: %v", err)
	}
	evs := published.snapshot()
	if len(evs) != 1 {
		t.Fatalf("published got %d events, want 1", len(evs))
	}
	ev := evs[0]
	if ev.Tenant != "acme" || ev.Role != "finance_agent" || ev.Version != "v9" {
		t.Fatalf("identity tuple mismatch: %+v", ev)
	}
	if ev.Operator != "alice@op" {
		t.Fatalf("Operator = %q, want alice@op", ev.Operator)
	}
	if ev.SHA != hexSHA(b.SHA) {
		t.Fatalf("SHA mismatch: got %q want %q", ev.SHA, hexSHA(b.SHA))
	}
	if ev.PublishedAt.IsZero() {
		t.Fatalf("PublishedAt must be populated")
	}
}

func TestAudit_NoSecretLeakage_ConstraintExprNotInSanitisedDecision(t *testing.T) {
	sink := &captureSink{}
	a := NewAuditor(sink, nil, nil, &auditFailCounter{}, NewFakeClock(time.Now()))

	full := Decision{
		Outcome:       OutcomeAllowWithRedaction,
		RuleIDs:       []RuleID{"rule_finance_agent_bigquery_prod_read_xyz"},
		RowFilter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue("acme")}}},
		RedactColumns: []string{"ssn", "dob"},
		PolicySHA:     "deadbeef",
		PolicyVersion: "v1",
	}
	if err := a.OnDecision(context.Background(), full, defaultOp(), defaultCaller()); err != nil {
		t.Fatalf("OnDecision: %v", err)
	}
	sanitised := full.Sanitise()
	if sanitised.RuleIDs != nil {
		t.Fatalf("sanitised RuleIDs = %v, want nil", sanitised.RuleIDs)
	}
	if sanitised.RowFilter.Root.Op != core.FilterOpUnspecified {
		t.Fatalf("sanitised RowFilter.Root.Op = %v, want Unspecified", sanitised.RowFilter.Root.Op)
	}
	if sanitised.RedactColumns != nil {
		t.Fatalf("sanitised RedactColumns = %v, want nil", sanitised.RedactColumns)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("sink got %d events, want 1", len(evs))
	}
	if len(evs[0].RuleIDs) == 0 {
		t.Fatalf("audit RuleIDs empty; want preserved")
	}
}

func TestAudit_SinkFailure_DoesNotPanic_ButReturnsError(t *testing.T) {
	boom := errors.New("sink down")
	sink := &errorSink{err: boom}
	counter := &auditFailCounter{}
	a := NewAuditor(sink, nil, nil, counter, NewFakeClock(time.Now()))

	d := Decision{
		Outcome:       OutcomeAllow,
		RuleIDs:       []RuleID{"rule_x"},
		PolicySHA:     "abc",
		PolicyVersion: "v1",
	}
	err := a.OnDecision(context.Background(), d, defaultOp(), defaultCaller())
	if err == nil {
		t.Fatalf("OnDecision must return sink error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want wrapped %v", err, boom)
	}
	if got := counter.n.Load(); got != 1 {
		t.Fatalf("failure counter = %d, want 1", got)
	}
}
