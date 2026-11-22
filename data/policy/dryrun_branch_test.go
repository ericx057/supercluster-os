package policy

import (
	"testing"
)

func TestDryRun_WithSampleSize_Applied(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(20, OutcomeAllow)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeDeny }
	rep := DryRun(policy, history, eval, WithSampleSize(3))
	if rep.NewlyDenied != 20 {
		t.Fatalf("NewlyDenied = %d, want 20", rep.NewlyDenied)
	}
	if len(rep.SampleNewDeny) != 3 {
		t.Fatalf("SampleNewDeny len = %d, want 3", len(rep.SampleNewDeny))
	}
}

func TestDryRun_SampleSizeAllow(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(10, OutcomeDeny)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeAllow }
	rep := DryRun(policy, history, eval, WithSampleSize(2))
	if len(rep.SampleNewAllow) != 2 {
		t.Fatalf("SampleNewAllow len = %d, want 2", len(rep.SampleNewAllow))
	}
}

func TestDryRun_WithSampleSize_NonPositiveIgnored(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(3, OutcomeAllow)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeDeny }
	rep := DryRun(policy, history, eval, WithSampleSize(0), WithSampleSize(-5))
	if len(rep.SampleNewDeny) != 3 {
		t.Fatalf("SampleNewDeny len = %d, want 3", len(rep.SampleNewDeny))
	}
}

func TestDryRun_WithMaxHistory_NonPositiveIgnored(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(7, OutcomeAllow)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeAllow }
	rep := DryRun(policy, history, eval, WithMaxHistory(0))
	if rep.Considered != 7 {
		t.Fatalf("Considered = %d, want 7 (no cap)", rep.Considered)
	}
}

func TestDryRun_OutcomeIsAllowish_AllOutcomes(t *testing.T) {
	if !outcomeIsAllowish(OutcomeAllow) {
		t.Error("Allow must be allowish")
	}
	if !outcomeIsAllowish(OutcomeAllowWithRedaction) {
		t.Error("AllowWithRedaction must be allowish")
	}
	if outcomeIsAllowish(OutcomeDeny) {
		t.Error("Deny must not be allowish")
	}
	if outcomeIsAllowish(OutcomeRateLimited) {
		t.Error("RateLimited must not be allowish")
	}
	if outcomeIsAllowish(OutcomeApprovalRequired) {
		t.Error("ApprovalRequired must not be allowish")
	}
	if outcomeIsAllowish(OutcomeUnspecified) {
		t.Error("Unspecified must not be allowish")
	}
}

func TestDryRun_NoFlip_Counted(t *testing.T) {
	policy := mustParse(t, onePolicyYAML).AssignRuleIDs()
	history := makeAuditHistory(5, OutcomeAllow)
	eval := func(p Policy, op Operation, c Caller) Outcome { return OutcomeAllow }
	rep := DryRun(policy, history, eval)
	if rep.Considered != 5 {
		t.Fatalf("Considered = %d, want 5", rep.Considered)
	}
	if rep.NewlyDenied+rep.NewlyAllowed != 0 {
		t.Fatalf("expected no flips, got NewlyDenied=%d NewlyAllowed=%d", rep.NewlyDenied, rep.NewlyAllowed)
	}
}
