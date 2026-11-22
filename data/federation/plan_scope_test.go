package federation

import (
	"context"
	"errors"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

func newTwoSourcePlanner(t *testing.T) *Planner {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK, RateCeilingPerMin: 700}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "payroll", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{
			{Name: "tickets", Kind: "table", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}}},
		}},
		"payroll": {SourceID: "payroll", Objects: []core.SchemaObject{
			{Name: "salaries", Kind: "table", Columns: []core.SchemaColumn{{Name: "amount"}, {Name: "cust_id"}}},
		}},
	}}
	links := catalog.NewInMemoryEntityLinks()
	return NewPlanner(catalog.NewUnifiedCatalog(reg, src, links), DefaultBounds())
}

func TestPlanScopeIntersection(t *testing.T) {
	p := newTwoSourcePlanner(t)
	q := FederatedQuery{Targets: []Target{
		{Source: "zendesk", Object: "tickets"},
		{Source: "payroll", Object: "salaries"},
	}}

	tests := []struct {
		name    string
		scope   agent.Scope
		wantErr bool
	}{
		{"operator All passes", agent.Scope{All: true}, false},
		{"both sources in scope passes", agent.Scope{Sources: []string{"zendesk", "payroll"}}, false},
		{"one source out of scope denies whole plan", agent.Scope{Sources: []string{"zendesk"}}, true},
		{"empty scope denies", agent.Scope{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := p.Plan(context.Background(), "acme", tt.scope, q)
			if tt.wantErr {
				var ce *core.Error
				if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
					t.Fatalf("want PERMISSION_DENIED, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestPlanOutOfScopeIsIndistinguishableFromMissing(t *testing.T) {
	p := newTwoSourcePlanner(t)
	scope := agent.Scope{Sources: []string{"zendesk"}}
	refusal := func(q FederatedQuery) (core.ErrorCode, string) {
		t.Helper()
		_, err := p.Plan(context.Background(), "acme", scope, q)
		var ce *core.Error
		if !errors.As(err, &ce) {
			t.Fatalf("want a typed refusal, got %v", err)
		}
		return ce.Code, ce.Message
	}
	one := func(source, object string) FederatedQuery {
		return FederatedQuery{Targets: []Target{{Source: source, Object: object}}}
	}

	wantCode, _ := refusal(one("payroll", "salaries"))
	if wantCode != core.PERMISSION_DENIED {
		t.Fatalf("existing out-of-scope source: got %v, want PERMISSION_DENIED", wantCode)
	}
	if code, _ := refusal(one("payroll", "no_such_table")); code != wantCode {
		t.Fatalf("out-of-scope source, missing table: got %v, want %v", code, wantCode)
	}
	_, existingMsg := refusal(one("payroll", "salaries"))
	_, missingTableMsg := refusal(one("payroll", "no_such_table"))
	if existingMsg != missingTableMsg {
		t.Fatalf("table existence leaks: %q vs %q", existingMsg, missingTableMsg)
	}
	code, msg := refusal(one("ghost", "salaries"))
	if code != wantCode || msg != "scope_violation:ghost" {
		t.Fatalf("non-existent out-of-scope source: got %v %q, want %v scope_violation:ghost", code, msg, wantCode)
	}
	for _, q := range []FederatedQuery{
		{Targets: []Target{{Source: "zendesk", Object: "nope"}, {Source: "payroll", Object: "salaries"}}},
		{Targets: []Target{{Source: "zendesk", Object: "nope"}, {Source: "ghost", Object: "x"}}},
	} {
		if code, _ := refusal(q); code != wantCode {
			t.Fatalf("mixed plan: got %v, want %v", code, wantCode)
		}
	}
	if code, _ := refusal(one("zendesk", "nope")); code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("in-scope missing table: got %v, want SCHEMA_NOT_FOUND", code)
	}
}
