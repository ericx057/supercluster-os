package federation

import (
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

func buildAuditedGate(t *testing.T, yaml string, sink policy.AuditSink) (*policy.Gate, *policy.Service) {
	t.Helper()
	clk := policy.NewFakeClock(time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC))
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	bundle.Role = "reader"
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := policy.NewEngine(bundle,
		policy.WithCELEnv(env),
		policy.WithEngineClock(clk),
		policy.WithAuditSink(sink),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceClock(clk),
		policy.WithServiceDecisionSink(sink),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return policy.NewGate(svc), svc
}

func newCatalogFederator(t *testing.T, yaml string, roles RoleResolver, sink policy.AuditSink) *Federator {
	t.Helper()
	_, svc := buildAuditedGate(t, yaml, sink)
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "payroll", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{
			{Name: "tickets", Kind: "table"},
			{Name: "agents", Kind: "table"},
		}},
		"payroll": {SourceID: "payroll", Objects: []core.SchemaObject{
			{Name: "salaries", Kind: "table"},
		}},
	}}
	cat := catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
	return NewFederator(nil, Governors{Policy: svc, Roles: roles}, Provenance{}, nil, cat, DefaultBounds())
}

func eqFilter(field string, v core.FilterValue) core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{v}}}
}
