package quality

import "testing"

func TestUniqueness(t *testing.T) {
	m := uniqueness(ColumnAgg{Column: "id", TotalRows: 100, Distinct: 100}, Thresholds{MinDistinctRatio: 0.99})
	if m.Value != 1.0 || m.Severity != SeverityOK {
		t.Errorf("unique col = %+v", m)
	}
	low := uniqueness(ColumnAgg{Column: "status", TotalRows: 100, Distinct: 3}, Thresholds{MinDistinctRatio: 0.5})
	if low.Severity != SeverityFail {
		t.Errorf("low distinct severity = %v, want fail", low.Severity)
	}
	noGate := uniqueness(ColumnAgg{Column: "c", TotalRows: 100, Distinct: 1}, Thresholds{MinDistinctRatio: 0})
	if noGate.Severity != SeverityOK {
		t.Errorf("zero threshold must be SeverityOK, got %v", noGate.Severity)
	}
	atBoundary := uniqueness(ColumnAgg{Column: "c", TotalRows: 100, Distinct: 50}, Thresholds{MinDistinctRatio: 0.5})
	if atBoundary.Severity != SeverityOK {
		t.Errorf("rate == threshold must be SeverityOK (strict <), got %v", atBoundary.Severity)
	}
}

func TestCandidateKeys(t *testing.T) {
	groups := []TupleGroups{
		{Columns: []string{"email"}, TotalRows: 100, DistinctTuples: 100},
		{Columns: []string{"country"}, TotalRows: 100, DistinctTuples: 12},
		{Columns: []string{"a", "b", "c", "d"}, TotalRows: 100, DistinctTuples: 100},
	}
	keys := candidateKeys(groups, 3)
	if len(keys) != 1 {
		t.Fatalf("candidate keys = %d, want 1", len(keys))
	}
	if keys[0].Column != "email" || keys[0].Value != 1.0 {
		t.Errorf("key = %+v", keys[0])
	}
	if keys[0].Detail["arity"] != 1 {
		t.Errorf("arity detail = %v, want 1", keys[0].Detail["arity"])
	}
}

func TestCandidateKeysMaxArityZeroFallback(t *testing.T) {
	groups := []TupleGroups{
		{Columns: []string{"id"}, TotalRows: 10, DistinctTuples: 10},
	}
	keys := candidateKeys(groups, 0)
	if len(keys) != 1 {
		t.Fatalf("maxArity=0 fallback: candidate keys = %d, want 1", len(keys))
	}
}

func TestCandidateKeysTotalRowsZeroSkipped(t *testing.T) {
	groups := []TupleGroups{
		{Columns: []string{"id"}, TotalRows: 0, DistinctTuples: 0},
	}
	keys := candidateKeys(groups, 3)
	if len(keys) != 0 {
		t.Errorf("TotalRows=0 must be skipped: got %d keys", len(keys))
	}
}
