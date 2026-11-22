package policy

import (
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOperationRule_MarshalRoundTripPreservesScope(t *testing.T) {
	p := Policy{SchemaVersion: SupportedSchemaVersion, Agents: map[string]AgentPolicy{
		"analyst": {Sources: map[string]SourcePolicy{
			"wh": {Operations: []OperationRule{
				{Verb: VerbRead, Wildcard: true},
				{Verb: VerbRead, Tables: []string{"orders"}},
				{Verb: VerbWrite, TablesMatch: "^ledger_.*$"},
			}},
		}},
	}}
	raw, err := yaml.Marshal(p)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got, err := Parse(raw)
	if err != nil {
		t.Fatalf("re-parse failed:\n%s\nerr: %v", raw, err)
	}
	if n := len(got.Agents["analyst"].Sources["wh"].Operations); n != 3 {
		t.Fatalf("expected 3 operations after round-trip, got %d", n)
	}
	if _, allow := MatchRules(got, "analyst", Operation{Verb: VerbRead, Source: "wh", Table: "anything"}); len(allow) == 0 {
		t.Fatal("wildcard read rule lost its scope in the round-trip (C1 regression)")
	}
	if _, allow := MatchRules(got, "analyst", Operation{Verb: VerbRead, Source: "wh", Table: "orders"}); len(allow) == 0 {
		t.Fatal("explicit-table read rule lost 'orders' in the round-trip")
	}
}
