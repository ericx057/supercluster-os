package quality

import "testing"

func TestValidity(t *testing.T) {
	agg := ColumnAgg{Column: "email", TotalRows: 50, InvalidCount: 5}
	m := validity(agg, Thresholds{MaxInvalidRate: 0.05})
	if m.Family != FamilyValidity || m.Value != 0.1 {
		t.Fatalf("got %+v", m)
	}
	if m.Severity != SeverityFail {
		t.Errorf("severity = %v, want fail (0.1 > 0.05)", m.Severity)
	}
	if validity(ColumnAgg{Column: "c"}, Thresholds{MaxInvalidRate: 0.01}).Severity != SeverityOK {
		t.Error("empty table must be OK")
	}
	if validity(ColumnAgg{Column: "c", TotalRows: 100, InvalidCount: 50}, Thresholds{MaxInvalidRate: 0}).Severity != SeverityOK {
		t.Error("zero threshold must be SeverityOK")
	}
	atBound := validity(ColumnAgg{Column: "c", TotalRows: 100, InvalidCount: 5}, Thresholds{MaxInvalidRate: 0.05})
	if atBound.Severity != SeverityOK {
		t.Errorf("rate == threshold must be SeverityOK (strict >), got %v", atBound.Severity)
	}
}
