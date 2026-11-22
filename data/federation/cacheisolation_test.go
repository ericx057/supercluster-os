package federation

import (
	"context"
	"errors"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

const perAgentRowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            row_filter: "row['cust_id'] == caller.agent_id"
`

const constrainedReadYAML = `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            constraints:
              - "caller.region == 'us-east-1'"
`

func isolationFederator(t *testing.T, policyYAML string) (*Federator, *countingBackend) {
	t.Helper()
	gate, svc := buildGate(t, policyYAML)
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{
			{Name: "tickets", Kind: "table", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}, {Name: "id"}}},
		}},
	}}
	cat := catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
	backend := &countingBackend{
		stubAdapter: stubAdapter{
			cols: []string{"cust_id", "id", "status"},
			rows: [][]any{{"agent-A", "t1", "open"}, {"agent-B", "t2", "open"}},
		},
		reg: reg,
	}
	deps := mapDeps{"zendesk": LegDeps{
		Adapter: backend,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      readOpFor("zendesk"),
		Caller:  policy.Caller{AgentID: "boot", Role: "reader", TenantID: "acme", Region: "us-east-1"},
		Meta:    testMeta(),
	}}
	now := time.Now()
	c, err := cache.New(64, 30*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: nopLineage{}, Audit: &countingAudit{}},
		deps,
		cat,
		DefaultBounds(),
		WithCache(c),
	)
	return f, backend
}

func TestFederator_PerAgentRowFilterIsNeverServedToAnotherAgent(t *testing.T) {
	f, backend := isolationFederator(t, perAgentRowFilterYAML)
	ctx := context.Background()

	resA, err := f.Query(ctx, ticketAgent("agent-A"), ticketQuery)
	if err != nil {
		t.Fatal(err)
	}
	if resA.RowCount != 1 || resA.Records[0].Fields["cust_id"] != "agent-A" {
		t.Fatalf("agent-A's own read is already wrong: %v", resA.Records)
	}

	resB, err := f.Query(ctx, ticketAgent("agent-B"), ticketQuery)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range resB.Records {
		if r.Fields["cust_id"] == "agent-A" {
			t.Fatalf("agent-B was served agent-A's row through the cache: %v", r.Fields)
		}
	}
	if backend.Calls() != 2 {
		t.Fatalf("backend calls = %d, want 2: one shared execution means one shared row set",
			backend.Calls())
	}
}

func TestFederator_RoleScopedReadStillSharesOneEntry(t *testing.T) {
	const roleOnlyYAML = `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
`
	f, backend := isolationFederator(t, roleOnlyYAML)
	ctx := context.Background()

	if _, err := f.Query(ctx, ticketAgent("agent-A"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Query(ctx, ticketAgent("agent-B"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if backend.Calls() != 1 {
		t.Fatalf("backend calls = %d, want 1: two agents under one role with no "+
			"per-agent rule must still share an entry", backend.Calls())
	}
}

func TestQueryKey_ConstrainedReadRefusesToCache(t *testing.T) {
	f, _ := isolationFederator(t, constrainedReadYAML)
	p := agent.Principal{Tenant: "acme", AgentID: "agent-A", Scope: agent.Scope{Sources: []string{"zendesk"}}}

	_, err := f.queryKey(context.Background(), p, ticketQuery, "")
	if !errors.Is(err, errUncacheable) {
		t.Fatalf("err = %v, want errUncacheable: a constraint evaluates over inputs no key carries", err)
	}
}

func TestFederator_ConstrainedReadsDoNotShareResults(t *testing.T) {
	f, backend := isolationFederator(t, constrainedReadYAML)
	ctx := context.Background()

	if _, err := f.Query(ctx, ticketAgent("agent-A"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Query(ctx, ticketAgent("agent-B"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if backend.Calls() != 2 {
		t.Fatalf("backend calls = %d, want 2: a constrained read must be re-gated per caller",
			backend.Calls())
	}
}

func TestQueryKey_UnpinnableCallerAttrRefusesToCache(t *testing.T) {
	f, p, q := keyFixture(t)
	f.scopeFn = func(string) policy.ResultCacheScope {
		return policy.ResultCacheScope{Cacheable: true, PinCallerAttrs: []string{"department"}}
	}
	if _, err := f.queryKey(context.Background(), p, q, ""); !errors.Is(err, errUncacheable) {
		t.Fatalf("err = %v, want errUncacheable for an attribute the key cannot pin", err)
	}
}

func TestResultCacheScope_UnwiredServiceIsUnconstrained(t *testing.T) {
	got := resultCacheScope(nil, "acme")
	if !got.Cacheable || len(got.PinCallerAttrs) != 0 {
		t.Fatalf("unwired = %+v, want cacheable with no pins", got)
	}
}
