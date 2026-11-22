package policy

import (
	"strings"
	"testing"
)

func TestDiff_ModifiedFields_AllChannels(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            constraints: ["a < 1"]
            row_filter: "x > 0"
            filters_required: [tenant_id]
            approval_required: ["caller.role == 'admin'"]
            redact_response: [pii]
            audit_required: false
            columns:
              include: [id]
              exclude: [secret]
            cost_caps:
              bigquery_bytes_per_day: 1000
            tables_exclude: [bad]
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            constraints: ["a < 2"]
            row_filter: "x > 1"
            filters_required: [other]
            approval_required: ["true"]
            redact_response: [other_pii]
            audit_required: true
            columns:
              include: [name]
              exclude: [other]
            cost_caps:
              bigquery_bytes_per_day: 2000
            tables_exclude: [worse]
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Modified) != 1 {
		t.Fatalf("Modified = %d, want 1", len(d.Modified))
	}
	got := d.Modified[0].FieldsChanged
	want := []string{
		"constraints", "row_filter", "filters_required",
		"approval_required", "redact_response", "audit_required",
		"columns", "cost_caps", "tables_exclude",
	}
	set := make(map[string]bool, len(got))
	for _, f := range got {
		set[f] = true
	}
	for _, w := range want {
		if !set[w] {
			t.Errorf("FieldsChanged missing %q: got %v", w, got)
		}
	}
}

func TestDiff_AddedWithoutPrevBucket(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
          - verb: write
            schema: public
            tables: [ledger]
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Added) != 1 {
		t.Fatalf("Added len = %d, want 1", len(d.Added))
	}
}

func TestDiff_WildcardProjects_AllTables(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: "*"
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	for _, ch := range d.EffectiveDelta {
		if ch.Kind == EffectiveLost {
			t.Fatalf("unexpected LOST under wildcard widening: %+v", ch)
		}
	}
}

func TestDiff_RegexProjects_Matches(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
          - verb: read
            schema: public
            tables: [ledger]
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables_match: "^accounts$"
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	found := false
	for _, ch := range d.EffectiveDelta {
		if ch.Kind == EffectiveLost && ch.Table == "ledger" {
			found = true
		}
	}
	if !found {
		t.Fatalf("want LOST/ledger, got %+v", d.EffectiveDelta)
	}
}

func TestDiff_HumanReadable_AllSections(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "amount > 0"
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [ledger]
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "amount > 100"
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	out := d.String()
	if !strings.Contains(out, "added") && !strings.Contains(out, "modified") && !strings.Contains(out, "GAINED") {
		t.Fatalf("Diff.String missing expected sections, got %q", out)
	}
}

func TestDiff_RemovedAndAddedInSameBucket(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "x > 0"
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "x > 1"
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "x > 2"
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Modified)+len(d.Removed) < 2 {
		t.Fatalf("expected ≥2 entries across Modified+Removed, got M=%d R=%d", len(d.Modified), len(d.Removed))
	}
}

func TestDiff_AddedInSameBucket(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "x > 0"
`
	nextYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "x > 1"
          - verb: read
            schema: public
            tables: [accounts]
            row_filter: "x > 2"
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Modified)+len(d.Added) < 2 {
		t.Fatalf("expected ≥2 across Modified+Added, got M=%d A=%d", len(d.Modified), len(d.Added))
	}
}

func TestDiff_EqualFnCorners(t *testing.T) {
	if equalStringSlices([]string{"a"}, []string{"a", "b"}) {
		t.Fatal("different lengths must not be equal")
	}
	if equalStringSlices([]string{"a"}, []string{"b"}) {
		t.Fatal("different content must not be equal")
	}
	if equalColumnScope(nil, &ColumnScope{Include: []string{"a"}}) {
		t.Fatal("nil vs non-nil must not be equal")
	}
	if equalColumnScope(&ColumnScope{Include: []string{"a"}}, nil) {
		t.Fatal("non-nil vs nil must not be equal")
	}
	if !equalColumnScope(nil, nil) {
		t.Fatal("nil vs nil must be equal")
	}
	if equalCostCaps(nil, &CostCaps{BigQueryBytesPerDay: 1}) {
		t.Fatal("nil vs non-nil costcaps must not be equal")
	}
	if equalCostCaps(&CostCaps{BigQueryBytesPerDay: 1}, nil) {
		t.Fatal("non-nil vs nil costcaps must not be equal")
	}
	if !equalCostCaps(nil, nil) {
		t.Fatal("nil vs nil costcaps must be equal")
	}
	if minInt(5, 3) != 3 {
		t.Fatal("minInt(5,3) != 3")
	}
}

func TestDiff_SortDeterminism(t *testing.T) {
	prevYAML := emptyPolicyYAML
	nextYAML := `
schema_version: 1
agents:
  zeta:
    sources:
      src_b:
        operations:
          - verb: write
            schema: public
            tables: [accounts, ledger]
  alpha:
    sources:
      src_a:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Added) < 2 {
		t.Fatalf("want ≥2 added, got %d", len(d.Added))
	}
	if d.Added[0].Agent != "alpha" {
		t.Fatalf("Added[0].Agent = %q, want alpha", d.Added[0].Agent)
	}
	if len(d.EffectiveDelta) > 1 {
		for i := 1; i < len(d.EffectiveDelta); i++ {
			if d.EffectiveDelta[i-1].Agent > d.EffectiveDelta[i].Agent {
				t.Fatalf("EffectiveDelta not sorted at index %d", i)
			}
		}
	}
}
