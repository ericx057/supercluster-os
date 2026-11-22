package policy

import (
	"testing"
	"time"
)

func makeAuditHistory(n int, prior Outcome) []AuditRecord {
	out := make([]AuditRecord, n)
	base := time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		out[i] = AuditRecord{
			TS:     base.Add(time.Duration(i) * time.Second),
			Caller: Caller{AgentID: "a", Role: "r", TenantID: "t"},
			Op: Operation{
				Verb:   VerbRead,
				Source: "src",
				Schema: "public",
				Table:  "accounts",
			},
			OldOutcome: prior,
		}
	}
	return out
}

func TestDryRun_NoTraffic_EmptyImpact(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeAllow }
	rep := DryRun(policy, nil, eval)
	if rep.Considered != 0 {
		t.Fatalf("Considered = %d, want 0", rep.Considered)
	}
	if rep.NewlyDenied != 0 {
		t.Fatalf("NewlyDenied = %d, want 0", rep.NewlyDenied)
	}
	if rep.NewlyAllowed != 0 {
		t.Fatalf("NewlyAllowed = %d, want 0", rep.NewlyAllowed)
	}
}

func TestDryRun_TenPctNowDenied(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(100, OutcomeAllow)
	count := 0
	eval := func(p Policy, op Operation, c Caller) Outcome {
		count++
		if count <= 10 {
			return OutcomeDeny
		}
		return OutcomeAllow
	}
	rep := DryRun(policy, history, eval)
	if rep.Considered != 100 {
		t.Fatalf("Considered = %d, want 100", rep.Considered)
	}
	if rep.NewlyDenied != 10 {
		t.Fatalf("NewlyDenied = %d, want 10", rep.NewlyDenied)
	}
	if rep.NewlyAllowed != 0 {
		t.Fatalf("NewlyAllowed = %d, want 0", rep.NewlyAllowed)
	}
}

func TestDryRun_NewAllow_Surfaces(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(10, OutcomeDeny)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeAllow }
	rep := DryRun(policy, history, eval)
	if rep.NewlyAllowed != 10 {
		t.Fatalf("NewlyAllowed = %d, want 10", rep.NewlyAllowed)
	}
	if rep.NewlyDenied != 0 {
		t.Fatalf("NewlyDenied = %d, want 0", rep.NewlyDenied)
	}
}

func TestDryRun_Bounded_AuditWindow(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(50, OutcomeAllow)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeAllow }
	rep := DryRun(policy, history, eval, WithMaxHistory(20))
	if rep.Considered != 20 {
		t.Fatalf("Considered = %d, want 20 (WithMaxHistory(20) truncation)", rep.Considered)
	}
}

func TestDryRun_NilEvaluator_NoPanic_ReturnsZeroReport(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(10, OutcomeAllow)
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("DryRun with nil Evaluator panicked: %v", r)
		}
	}()
	rep := DryRun(policy, history, nil)
	if rep.Considered != 0 || rep.NewlyAllowed != 0 || rep.NewlyDenied != 0 {
		t.Fatalf("expected zero DryRunReport, got %+v", rep)
	}
}
