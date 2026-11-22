package policy

import (
	"context"
	"testing"
)

func missingRoleEngine(t *testing.T) *Engine {
	t.Helper()
	p := Policy{SchemaVersion: SupportedSchemaVersion, Agents: map[string]AgentPolicy{
		"reader": {Sources: map[string]SourcePolicy{
			"app_db": {Operations: []OperationRule{{Verb: VerbRead, Wildcard: true}}},
		}},
		"blocked": {Deny: []DenyRule{{Source: "app_db", Reason: "role denied"}}},
	}}
	b := NewBundleFromPolicy("acme", p, nil, "missingrole-v1")
	b.Role = "reader"
	e, err := NewEngine(b)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	return e
}

func TestEvaluate_RolelessCallerIsMissingRoleNotOutOfScope(t *testing.T) {
	e := missingRoleEngine(t)
	op := Operation{Verb: VerbRead, Source: "app_db", Table: "orders"}

	d, err := e.Evaluate(context.Background(), op, Caller{TenantID: "acme"})
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("a roleless caller must still deny, got %v", d.Outcome)
	}
	if d.Reason != ReasonMissingRole {
		t.Fatalf("reason = %q, want %q", d.Reason, ReasonMissingRole)
	}
}

func TestEvaluate_RoledCallerStillOutOfScope(t *testing.T) {
	e := missingRoleEngine(t)
	d, err := e.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "other_db", Table: "orders"},
		Caller{TenantID: "acme", Role: "reader"})
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if d.Reason != ReasonOutOfScope {
		t.Fatalf("reason = %q, want %q", d.Reason, ReasonOutOfScope)
	}
}

func TestEvaluate_DenyOutranksMissingRole(t *testing.T) {
	p := Policy{SchemaVersion: SupportedSchemaVersion,
		Defaults: &AgentPolicy{Deny: []DenyRule{{Source: "app_db", Reason: "tenant deny"}}},
		Agents:   map[string]AgentPolicy{"reader": {}},
	}
	b := NewBundleFromPolicy("acme", p, nil, "missingrole-v2")
	b.Role = "reader"
	e, err := NewEngine(b)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	d, err := e.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "app_db", Table: "orders"},
		Caller{TenantID: "acme"})
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if d.Reason != ReasonTenantDeny {
		t.Fatalf("reason = %q, want %q (a real deny must outrank MISSING_ROLE)", d.Reason, ReasonTenantDeny)
	}
}

func TestMissingRoleIsAValidDenyReason(t *testing.T) {
	if !ReasonMissingRole.Valid() {
		t.Fatal("ReasonMissingRole must be in the DenyReason allowlist")
	}
}

func TestEvaluate_WhitespaceRoleIsMissingRoleNotOutOfScope(t *testing.T) {
	e := missingRoleEngine(t)
	op := Operation{Verb: VerbRead, Source: "app_db", Table: "orders"}

	d, err := e.Evaluate(context.Background(), op, Caller{TenantID: "acme", Role: "   "})
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if d.Reason != ReasonMissingRole {
		t.Fatalf("reason = %q, want %q (whitespace-only role must not be treated as a real role)", d.Reason, ReasonMissingRole)
	}
}
