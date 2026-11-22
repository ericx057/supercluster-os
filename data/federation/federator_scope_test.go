package federation

import (
	"context"
	"errors"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

func newTwoSourceFederator(t *testing.T) (*Federator, *fakeAudit) {
	t.Helper()
	gate, svc := buildGate(t, allowYAML)
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "payroll", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{
			{Name: "tickets", Kind: "table", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}, {Name: "id"}}},
		}},
		"payroll": {SourceID: "payroll", Objects: []core.SchemaObject{
			{Name: "salaries", Kind: "table", Columns: []core.SchemaColumn{{Name: "amount"}, {Name: "cust_id"}}},
		}},
	}}
	cat := catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
	le, as := &fakeLineage{}, &fakeAudit{}
	zendesk := &stubAdapter{
		cols: []string{"cust_id", "id", "status"},
		rows: [][]any{{"1", "t1", "open"}, {"2", "t2", "open"}, {"3", "t3", "open"}},
	}
	deps := mapDeps{"zendesk": LegDeps{
		Adapter: zendesk,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      readOpFor("zendesk"),
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}}
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: le, Audit: as},
		deps,
		cat,
		DefaultBounds(),
	)
	return f, as
}

func TestFederatorQuery_ScopeDenied(t *testing.T) {
	f, _ := newTwoSourceFederator(t)
	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", Scope: agent.Scope{Sources: []string{"zendesk"}}}
	_, err := f.Query(context.Background(), p, FederatedQuery{Targets: []Target{{Source: "payroll", Object: "salaries"}}})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}
}

func TestFederatorQuery_AmbiguousPrincipalDenied(t *testing.T) {
	f, _ := newTwoSourceFederator(t)
	p := agent.Principal{Tenant: "acme", AgentID: "agent-1"}
	_, err := f.Query(context.Background(), p, FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}
}

func TestFederatorCatalog_ScopeFiltered(t *testing.T) {
	f, _ := newTwoSourceFederator(t)
	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", Scope: agent.Scope{Sources: []string{"zendesk"}}}
	u, err := f.Catalog(context.Background(), p)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	if len(u.Sources) != 1 || u.Sources[0].Source != "zendesk" {
		t.Fatalf("scoped catalog leaked: %+v", u.Sources)
	}
	op, err := f.Catalog(context.Background(), operatorPrincipal("acme"))
	if err != nil || len(op.Sources) != 2 {
		t.Fatalf("operator catalog want 2 sources, got %+v err=%v", op.Sources, err)
	}
}

func TestFederatorQuery_AuditAttribution(t *testing.T) {
	f, sink := newTwoSourceFederator(t)
	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", Scope: agent.Scope{Sources: []string{"zendesk"}}}
	if _, err := f.Query(context.Background(), p, FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}}); err != nil {
		t.Fatalf("query: %v", err)
	}
	if sink.last.AgentID != "agent-1" {
		t.Fatalf("audit envelope not attributed: %+v", sink.last)
	}
}
