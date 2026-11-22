package quality

import "testing"

func TestConsistency(t *testing.T) {
	m := consistency(InvariantViolation{Invariant: "ship_date >= order_date", Violations: 4, TotalRows: 200})
	if m.Family != FamilyConsistency {
		t.Fatalf("family = %v", m.Family)
	}
	if m.Value != 0.02 || m.Severity != SeverityFail {
		t.Errorf("got value=%v sev=%v", m.Value, m.Severity)
	}
	if m.Label != "ship_date >= order_date" {
		t.Errorf("label = %q, want the invariant expression", m.Label)
	}
	if m.Detail["violations"] != 4 {
		t.Errorf("violations detail = %v", m.Detail["violations"])
	}
	if consistency(InvariantViolation{Invariant: "x", Violations: 0, TotalRows: 100}).Severity != SeverityOK {
		t.Error("zero violations must be OK")
	}
}
