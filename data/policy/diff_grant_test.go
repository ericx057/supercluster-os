package policy

import (
	"testing"
	"time"
)

func TestDiffPolicies_ReportsAGrantSwap(t *testing.T) {
	mk := func(grantID, agentID string, exp time.Time) Policy {
		return Policy{SchemaVersion: SupportedSchemaVersion, Agents: map[string]AgentPolicy{
			"analyst": {Sources: map[string]SourcePolicy{
				"wh": {Operations: []OperationRule{{
					Verb: VerbRead, Wildcard: true, AuditRequired: true,
					GrantID: grantID, GrantAgentID: agentID, GrantExpiresAt: exp,
				}}},
			}},
		}}
	}
	t0 := time.Date(2026, 8, 21, 10, 0, 0, 0, time.UTC)
	prev := mk("grantA", "alice", t0)
	next := mk("grantB", "", t0.Add(8*time.Hour))

	d := DiffPolicies(prev, next)
	if len(d.Added)+len(d.Removed)+len(d.Modified) == 0 {
		t.Fatalf("a grant swap diffed to nothing: %+v — an operator reviewing this change "+
			"would be shown an empty report for a widened emergency grant", d)
	}
	if len(d.Modified) != 1 {
		t.Fatalf("Modified = %+v, want the single paired rule", d.Modified)
	}
	got := map[string]bool{}
	for _, f := range d.Modified[0].FieldsChanged {
		got[f] = true
	}
	for _, want := range []string{"grant_id", "grant_expires_at", "grant_agent_id"} {
		if !got[want] {
			t.Errorf("FieldsChanged = %v, missing %q", d.Modified[0].FieldsChanged, want)
		}
	}
}
