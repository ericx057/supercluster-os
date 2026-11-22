package quality

import "testing"

func TestCompleteness(t *testing.T) {
	agg := ColumnAgg{Column: "email", TotalRows: 100, NullCount: 8, EmptyCount: 2}
	m := completeness(agg, Thresholds{MaxNullRate: 0.05})
	if m.Family != FamilyCompleteness || m.Column != "email" {
		t.Fatalf("family/column = %v/%q", m.Family, m.Column)
	}
	if m.Value != 0.10 {
		t.Errorf("value = %v, want 0.10", m.Value)
	}
	if m.Severity != SeverityFail {
		t.Errorf("severity = %v, want fail (0.10 > 0.05)", m.Severity)
	}
	if completeness(agg, Thresholds{}).Severity != SeverityOK {
		t.Error("no threshold should be SeverityOK")
	}
	if got := completeness(ColumnAgg{Column: "c"}, Thresholds{MaxNullRate: 0.01}); got.Value != 0 || got.Severity != SeverityOK {
		t.Errorf("empty table = %+v", got)
	}
	exact := completeness(ColumnAgg{Column: "c", TotalRows: 100, NullCount: 5}, Thresholds{MaxNullRate: 0.05})
	if exact.Severity != SeverityOK {
		t.Errorf("rate == threshold must be SeverityOK (strict >), got %v", exact.Severity)
	}
}
