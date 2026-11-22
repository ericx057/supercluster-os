package quality

import "testing"

func TestDuplicates(t *testing.T) {
	g := TupleGroups{Columns: []string{"ssn"}, TotalRows: 1000, DistinctTuples: 940, DuplicateGroups: 40, DuplicateRows: 60}
	m := duplicates(g, Thresholds{MaxDuplicateRate: 0.05})
	if m.Family != FamilyDuplicates || m.Column != "ssn" {
		t.Fatalf("got %+v", m)
	}
	if m.Value != 0.06 || m.Severity != SeverityFail {
		t.Errorf("value=%v sev=%v want 0.06/fail", m.Value, m.Severity)
	}
	if m.Detail["duplicate_groups"] != 40 {
		t.Errorf("groups detail = %v", m.Detail["duplicate_groups"])
	}
	if duplicates(TupleGroups{TotalRows: 10, DuplicateRows: 0}, Thresholds{MaxDuplicateRate: 0.01}).Severity != SeverityOK {
		t.Error("no duplicates must be OK")
	}
	empty := duplicates(TupleGroups{Columns: []string{"c"}, TotalRows: 0}, Thresholds{MaxDuplicateRate: 0.01})
	if empty.Value != 0 || empty.Severity != SeverityOK {
		t.Errorf("TotalRows=0: value=%v sev=%v, want 0/ok", empty.Value, empty.Severity)
	}
	noGate := duplicates(TupleGroups{Columns: []string{"c"}, TotalRows: 100, DuplicateRows: 50}, Thresholds{MaxDuplicateRate: 0})
	if noGate.Severity != SeverityOK {
		t.Errorf("zero threshold must be SeverityOK, got %v", noGate.Severity)
	}
	atBound := duplicates(TupleGroups{Columns: []string{"c"}, TotalRows: 100, DuplicateRows: 5}, Thresholds{MaxDuplicateRate: 0.05})
	if atBound.Severity != SeverityOK {
		t.Errorf("rate == threshold must be SeverityOK (strict >), got %v", atBound.Severity)
	}
}
