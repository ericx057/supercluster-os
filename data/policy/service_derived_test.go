package policy

import (
	"context"
	"testing"
)

func TestActivateDerivedPolicy(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	p := Policy{
		SchemaVersion: 1,
		Agents: map[string]AgentPolicy{
			"gateway_read": {
				Description: "derived read-only scope",
				Sources: map[string]SourcePolicy{
					"finance_db": {Operations: []OperationRule{{Verb: VerbRead, Wildcard: true}}},
				},
			},
		},
	}
	if err := svc.ActivateDerivedPolicy(context.Background(), "acme", "gateway_read", "derived-v1", p); err != nil {
		t.Fatalf("ActivateDerivedPolicy: %v", err)
	}

	caller := Caller{AgentID: "data-gateway", Role: "gateway_read", TenantID: "acme", IssuedBy: "data-gateway"}

	d, err := svc.Evaluate(context.Background(), Operation{Verb: VerbRead, Source: "finance_db"}, caller)
	if err != nil {
		t.Fatalf("Evaluate covered source: %v", err)
	}
	if d.Outcome != OutcomeAllow && d.Outcome != OutcomeAllowWithRedaction {
		t.Fatalf("covered source must allow, got %v (%v)", d.Outcome, d.Reason)
	}

	d, err = svc.Evaluate(context.Background(), Operation{Verb: VerbRead, Source: "other_db"}, caller)
	if err != nil {
		t.Fatalf("Evaluate uncovered source: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonOutOfScope {
		t.Fatalf("uncovered source must deny OUT_OF_SCOPE, got %v (%v)", d.Outcome, d.Reason)
	}

	bundles := svc.ListActiveBundles("acme")
	found := false
	for _, b := range bundles {
		if b.Role == "gateway_read" {
			found = true
		}
	}
	if !found {
		t.Fatalf("derived bundle not stored under its role; got %d bundles", len(bundles))
	}
}

func TestActivateDerivedPolicy_RequiresRole(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ActivateDerivedPolicy(context.Background(), "acme", "", "v", Policy{SchemaVersion: 1}); err == nil {
		t.Fatal("empty role must be refused")
	}
}
