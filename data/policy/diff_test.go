package policy

import (
	"strings"
	"testing"
)

const emptyPolicyYAML = `
schema_version: 1
agents: {}
`

const onePolicyYAML = `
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

func TestDiff_AddedRule(t *testing.T) {
	prev := mustParse(t, emptyPolicyYAML).AssignRuleIDs()
	next := mustParse(t, onePolicyYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Added) != 1 {
		t.Fatalf("Added len = %d, want 1", len(d.Added))
	}
	if len(d.Removed) != 0 {
		t.Fatalf("Removed len = %d, want 0", len(d.Removed))
	}
	if len(d.Modified) != 0 {
		t.Fatalf("Modified len = %d, want 0", len(d.Modified))
	}
}

func TestDiff_RemovedRule(t *testing.T) {
	prev := mustParse(t, onePolicyYAML).AssignRuleIDs()
	next := mustParse(t, emptyPolicyYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Removed) != 1 {
		t.Fatalf("Removed len = %d, want 1", len(d.Removed))
	}
	if len(d.Added) != 0 {
		t.Fatalf("Added len = %d, want 0", len(d.Added))
	}
	if len(d.Modified) != 0 {
		t.Fatalf("Modified len = %d, want 0", len(d.Modified))
	}
}

func TestDiff_ModifiedRule_FieldLevel(t *testing.T) {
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
            tables: [accounts]
            row_filter: "amount > 100"
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	if len(d.Modified) != 1 {
		t.Fatalf("Modified len = %d, want 1; got Added=%d Removed=%d",
			len(d.Modified), len(d.Added), len(d.Removed))
	}
	change := d.Modified[0]
	found := false
	for _, f := range change.FieldsChanged {
		if strings.Contains(strings.ToLower(f), "row_filter") {
			found = true
		}
	}
	if !found {
		t.Fatalf("FieldsChanged %v must include row_filter", change.FieldsChanged)
	}
}

func TestDiff_EffectivePermsDelta_AgentGainedTable(t *testing.T) {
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
            tables: [accounts, ledger]
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	found := false
	for _, ch := range d.EffectiveDelta {
		if ch.Kind == EffectiveGained &&
			ch.Agent == "finance_agent" &&
			ch.Source == "bigquery_prod" &&
			ch.Verb == VerbRead &&
			ch.Table == "ledger" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("want GAINED finance_agent/bigquery_prod/read/ledger; got %+v", d.EffectiveDelta)
	}
}

func TestDiff_EffectivePermsDelta_AgentLostTable(t *testing.T) {
	prevYAML := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts, ledger]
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
`
	prev := mustParse(t, prevYAML).AssignRuleIDs()
	next := mustParse(t, nextYAML).AssignRuleIDs()
	d := DiffPolicies(prev, next)
	found := false
	for _, ch := range d.EffectiveDelta {
		if ch.Kind == EffectiveLost &&
			ch.Agent == "finance_agent" &&
			ch.Source == "bigquery_prod" &&
			ch.Verb == VerbRead &&
			ch.Table == "ledger" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("want LOST finance_agent/bigquery_prod/read/ledger; got %+v", d.EffectiveDelta)
	}
}

func TestDiff_HumanReadable_Output_Stable(t *testing.T) {
	prev := mustParse(t, emptyPolicyYAML).AssignRuleIDs()
	next := mustParse(t, onePolicyYAML).AssignRuleIDs()
	d1 := DiffPolicies(prev, next)
	d2 := DiffPolicies(prev, next)
	s1, s2 := d1.String(), d2.String()
	if s1 != s2 {
		t.Fatalf("Diff.String not deterministic:\n--- A ---\n%s\n--- B ---\n%s", s1, s2)
	}
	if s1 == "" {
		t.Fatalf("Diff.String returned empty; want at least one Added line")
	}
}

func TestDiff_AssignsRuleIDs_If_Missing(t *testing.T) {
	prev := mustParse(t, emptyPolicyYAML)
	next := mustParse(t, onePolicyYAML)
	d := DiffPolicies(prev, next)
	if len(d.Added) != 1 {
		t.Fatalf("Added = %d, want 1 (the new rule); raw diff: %+v", len(d.Added), d)
	}
	if d.Added[0].RuleID == "" {
		t.Fatalf("Added[0].RuleID is empty; DiffPolicies must AssignRuleIDs internally")
	}
}
