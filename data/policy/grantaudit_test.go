package policy

import (
	"context"
	"testing"
	"time"
)

func grantAuditEngine(t *testing.T, p Policy) (*Engine, *captureSink) {
	t.Helper()
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	sink := &captureSink{}
	bundle := NewBundleFromPolicy("acme", p, []byte("grant-audit-test"), "v1")
	bundle.Role = "analyst"
	eng, err := NewEngine(bundle,
		WithCELEnv(env),
		WithEngineClock(NewFakeClock(grantTestNow)),
		WithAuditSink(sink),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return eng, sink
}

func lastEvent(t *testing.T, s *captureSink) PolicyDecisionEvent {
	t.Helper()
	evs := s.snapshot()
	if len(evs) == 0 {
		t.Fatal("no PolicyDecisionEvent was emitted")
	}
	return evs[len(evs)-1]
}

func TestGrantAudit_WidenedReadNamesTheGrant(t *testing.T) {
	eng, sink := grantAuditEngine(t, grantPolicy("vault-eu", nil, grantTestNow.Add(time.Hour)))

	d, err := eng.Evaluate(context.Background(),
		Operation{Source: "vault-eu", Table: "ledger", Verb: VerbRead}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("outcome = %v, want ALLOW (the grant should have widened this read)", d.Outcome)
	}

	ev := lastEvent(t, sink)
	if ev.BreakGlassGrantID != "bg-1" {
		t.Errorf("audit BreakGlassGrantID = %q, want %q — a read allowed only by a grant "+
			"must be attributable to it from the chain alone", ev.BreakGlassGrantID, "bg-1")
	}
}

func TestGrantAudit_OrdinaryReadIsNotCreditedToAnOpenGrant(t *testing.T) {
	eng, sink := grantAuditEngine(t, grantPolicy("vault-eu", nil, grantTestNow.Add(time.Hour)))

	d, err := eng.Evaluate(context.Background(),
		Operation{Source: "warehouse-us", Table: "orders", Verb: VerbRead}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("outcome = %v, want ALLOW (ordinary policy permits this read)", d.Outcome)
	}

	ev := lastEvent(t, sink)
	if ev.BreakGlassGrantID != "" {
		t.Errorf("audit BreakGlassGrantID = %q, want empty — this read was permitted by "+
			"ordinary policy and must not be attributed to an unrelated open grant",
			ev.BreakGlassGrantID)
	}
}

func TestGrantAudit_SameSourceOrdinaryReadIsNotCreditedToTheGrant(t *testing.T) {
	eng, sink := grantAuditEngine(t, grantPolicy("warehouse-us", nil, grantTestNow.Add(time.Hour)))

	d, err := eng.Evaluate(context.Background(),
		Operation{Source: "warehouse-us", Table: "orders", Verb: VerbRead}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("outcome = %v, want ALLOW (ordinary policy permits this read)", d.Outcome)
	}

	ev := lastEvent(t, sink)
	if ev.BreakGlassGrantID != "" {
		t.Errorf("audit BreakGlassGrantID = %q, want empty — ordinary policy already "+
			"permitted this read, and crediting the grant makes \"what did grant X let "+
			"through\" over-report most of the source's traffic", ev.BreakGlassGrantID)
	}
}

func TestGrantAudit_SameSourceWidenedReadStillNamesTheGrant(t *testing.T) {
	eng, sink := grantAuditEngine(t, grantPolicy("warehouse-us", nil, grantTestNow.Add(time.Hour)))

	d, err := eng.Evaluate(context.Background(),
		Operation{Source: "warehouse-us", Table: "ssn", Verb: VerbRead}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("outcome = %v, want ALLOW (the grant should have widened this read)", d.Outcome)
	}

	ev := lastEvent(t, sink)
	if ev.BreakGlassGrantID != "bg-1" {
		t.Errorf("audit BreakGlassGrantID = %q, want %q — only the grant reached this "+
			"table, so the chain must attribute it", ev.BreakGlassGrantID, "bg-1")
	}
}

func TestGrantAudit_LapsedGrantRecordsTheOrdinaryDenial(t *testing.T) {
	eng, sink := grantAuditEngine(t, grantPolicy("vault-eu", nil, grantTestNow.Add(-time.Minute)))

	d, err := eng.Evaluate(context.Background(),
		Operation{Source: "vault-eu", Table: "ledger", Verb: VerbRead}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("outcome = %v, want DENY — the grant has lapsed", d.Outcome)
	}
	if d.Reason != ReasonOutOfScope {
		t.Fatalf("reason = %v, want %v — a lapsed grant must leave the ordinary denial "+
			"rather than substitute one of its own", d.Reason, ReasonOutOfScope)
	}

	ev := lastEvent(t, sink)
	if ev.BreakGlassGrantID != "" {
		t.Errorf("audit BreakGlassGrantID = %q, want empty — a lapsed grant authorised "+
			"nothing here, and naming it puts the grant at the scene of a denial it "+
			"had no part in", ev.BreakGlassGrantID)
	}
	if ev.Outcome != OutcomeDeny {
		t.Errorf("audit outcome = %v, want DENY", ev.Outcome)
	}
}

func TestGrantAudit_BreakGlassIDIsNotTheApprovalGrantWindow(t *testing.T) {
	eng, sink := grantAuditEngine(t, grantPolicy("vault-eu", nil, grantTestNow.Add(time.Hour)))

	if _, err := eng.Evaluate(context.Background(),
		Operation{Source: "vault-eu", Table: "ledger", Verb: VerbRead}, grantCaller()); err != nil {
		t.Fatalf("Evaluate: %v", err)
	}

	ev := lastEvent(t, sink)
	if ev.BreakGlassGrantID == "" {
		t.Fatal("precondition: expected the break-glass grant to be attributed")
	}
	if !ev.GrantExpiresAt.IsZero() {
		t.Errorf("GrantExpiresAt = %v, want zero — that field is the approval grant's "+
			"window and a break-glass read must not populate it", ev.GrantExpiresAt)
	}
}
