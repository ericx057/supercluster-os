package federation

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

type countingBackend struct {
	stubAdapter
	reg   *registry.InMemoryConnectorCatalog
	calls atomic.Int32
}

func (a *countingBackend) Stream(ctx context.Context, c core.Connection, q core.Query) (core.ResultStream, error) {
	a.calls.Add(1)
	return a.stubAdapter.Stream(ctx, c, q)
}

func (a *countingBackend) Calls() int { return int(a.calls.Load()) }

type countingAudit struct {
	n   atomic.Int32
	mu  sync.Mutex
	env []audit.Envelope
}

func (a *countingAudit) Append(_ context.Context, e audit.Envelope) error {
	a.n.Add(1)
	a.mu.Lock()
	a.env = append(a.env, e)
	a.mu.Unlock()
	return nil
}

func (a *countingAudit) Count() int { return int(a.n.Load()) }

func (a *countingAudit) All() []audit.Envelope {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]audit.Envelope(nil), a.env...)
}

func newCountingFederator(t *testing.T) (*Federator, *countingBackend, *countingAudit) {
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
	backend := &countingBackend{
		stubAdapter: stubAdapter{
			cols: []string{"cust_id", "id", "status"},
			rows: [][]any{{"1", "t1", "open"}, {"2", "t2", "open"}, {"3", "t3", "open"}},
		},
		reg: reg,
	}
	sink := &countingAudit{}
	deps := mapDeps{"zendesk": LegDeps{
		Adapter: backend,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      readOpFor("zendesk"),
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}}
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: nopLineage{}, Audit: sink},
		deps,
		cat,
		DefaultBounds(),
	)
	return f, backend, sink
}

func cachedFixture(t *testing.T) (*Federator, *countingBackend, *countingAudit) {
	t.Helper()
	f, backend, sink := newCountingFederator(t)
	now := time.Now()
	c, err := cache.New(64, 30*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	WithCache(c)(f)
	f.epochFn = func(string) string { return "epoch-1" }
	return f, backend, sink
}

func enableTestCache(t *testing.T, f *Federator) {
	t.Helper()
	now := time.Now()
	c, err := cache.New(64, 30*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	WithCache(c)(f)
	f.epochFn = func(string) string { return "epoch-1" }
}

func advanceFixtureLastSync(t *testing.T, backend *countingBackend, tenant, source string, delta time.Duration) {
	t.Helper()
	if err := backend.reg.Upsert(tenant, registry.ConnectorEntry{
		SourceID:  source,
		AuthState: registry.AuthStateOK,
		LastSync:  time.Unix(0, 0).Add(delta),
	}); err != nil {
		t.Fatal(err)
	}
}

func ticketAgent(id string) agent.Principal {
	return agent.Principal{Tenant: "acme", AgentID: id, Scope: agent.Scope{Sources: []string{"zendesk"}}}
}

var ticketQuery = FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}}

func TestFederator_NIdenticalQueriesOneBackendCall(t *testing.T) {
	f, backend, sink := cachedFixture(t)
	const n = 25
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := f.Query(context.Background(), ticketAgent("agent-A"), ticketQuery); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := backend.Calls(); got != 1 {
		t.Fatalf("backend called %d times for %d identical queries, want 1", got, n)
	}
	if got := sink.Count(); got != n {
		t.Fatalf("audit entries %d, want %d (one per caller)", got, n)
	}
}

func TestFederator_NoCrossBoundaryServe(t *testing.T) {
	f, backend, _ := cachedFixture(t)
	must := func(p agent.Principal) {
		t.Helper()
		if _, err := f.Query(context.Background(), p, ticketQuery); err != nil {
			t.Fatal(err)
		}
	}
	must(ticketAgent("agent-A"))
	must(ticketAgent("agent-B"))
	if backend.Calls() != 1 {
		t.Fatalf("same-scope agents must share: %d", backend.Calls())
	}
	wider := agent.Principal{Tenant: "acme", AgentID: "agent-C", Scope: agent.Scope{Sources: []string{"zendesk", "payroll"}}}
	must(wider)
	if backend.Calls() != 2 {
		t.Fatalf("different scope must NOT share: %d", backend.Calls())
	}
	f.epochFn = func(string) string { return "epoch-2" }
	must(ticketAgent("agent-A"))
	if backend.Calls() != 3 {
		t.Fatalf("policy epoch bump must invalidate: %d", backend.Calls())
	}
}

func TestFederator_TenXAgentsSameFootprint(t *testing.T) {
	for _, n := range []int{10, 100} {
		f, backend, _ := cachedFixture(t)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = f.Query(context.Background(), ticketAgent("agent-A"), ticketQuery)
			}()
		}
		wg.Wait()
		if backend.Calls() != 1 {
			t.Fatalf("N=%d: backend calls = %d, want 1", n, backend.Calls())
		}
	}
}

func TestFederator_ResultMutationDoesNotPoisonCache(t *testing.T) {
	f, _, _ := cachedFixture(t)
	r1, err := f.Query(context.Background(), ticketAgent("a"), ticketQuery)
	if err != nil {
		t.Fatal(err)
	}
	if len(r1.Records) > 0 {
		for k := range r1.Records[0].Fields {
			r1.Records[0].Fields[k] = "POISON"
		}
	}
	r2, err := f.Query(context.Background(), ticketAgent("a"), ticketQuery)
	if err != nil {
		t.Fatal(err)
	}
	if len(r2.Records) > 0 {
		for _, v := range r2.Records[0].Fields {
			if v == "POISON" {
				t.Fatal("cache entry was mutated through a returned result")
			}
		}
	}
}

func TestFederator_KeyErrorFallsBackToUncached(t *testing.T) {
	f, backend, _ := cachedFixture(t)
	emptyReg := registry.NewInMemoryConnectorCatalog()
	f.cat = catalog.NewUnifiedCatalog(emptyReg, &planStubSchemas{schemas: map[string]core.Schema{}}, catalog.NewInMemoryEntityLinks())
	if _, err := f.Query(context.Background(), ticketAgent("a"), ticketQuery); err != nil {
		t.Fatalf("key error must fall back to a governed uncached run, got %v", err)
	}
	if _, err := f.Query(context.Background(), ticketAgent("a"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if backend.Calls() != 2 {
		t.Fatalf("key-error path must execute uncached each time: %d", backend.Calls())
	}
}

func TestFederator_SyncAdvanceInvalidates(t *testing.T) {
	f, backend, _ := cachedFixture(t)
	if _, err := f.Query(context.Background(), ticketAgent("a"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	advanceFixtureLastSync(t, backend, "acme", "zendesk", time.Minute)
	if _, err := f.Query(context.Background(), ticketAgent("a"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if backend.Calls() != 2 {
		t.Fatalf("sync advance must invalidate: %d", backend.Calls())
	}
}

type fakeResidencyEpoch struct {
	mu     sync.Mutex
	epoch  string
	tenant string
}

func newFakeResidencyEpoch(epoch string) *fakeResidencyEpoch {
	return &fakeResidencyEpoch{epoch: epoch}
}

func (r *fakeResidencyEpoch) ResidencyEpoch(tenant string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tenant = tenant
	return r.epoch
}

func (r *fakeResidencyEpoch) set(epoch string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.epoch = epoch
}

func (r *fakeResidencyEpoch) lastTenant() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tenant
}

func TestFederator_ResidencyChangeInvalidatesCache(t *testing.T) {
	f, backend, _ := cachedFixture(t)
	src := newFakeResidencyEpoch("console|us-east-1,eu-west-1")
	f.gov.Residency = src

	read := func(step string) {
		t.Helper()
		if _, err := f.Query(context.Background(), ticketAgent("agent-A"), ticketQuery); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	read("first read")
	read("second read, same policy")
	if backend.Calls() != 1 {
		t.Fatalf("an unchanged residency policy must still share the entry: %d backend calls, want 1", backend.Calls())
	}
	src.set("console|eu-west-1")
	read("after the revocation")
	if backend.Calls() != 2 {
		t.Fatalf("a residency change did not orphan the cached entry: %d backend calls, want 2 — the read was served from cache, so no leg ran and CheckRequest was never called", backend.Calls())
	}

	src.set("unreadable")
	read("after the store failed")
	if backend.Calls() != 3 {
		t.Fatalf("a residency store that stopped being readable did not orphan the cached entry: %d backend calls, want 3", backend.Calls())
	}
	if got := src.lastTenant(); got != "acme" {
		t.Fatalf("the key asked for tenant %q, want acme — a fingerprint resolved for the wrong tenant invalidates on the wrong events", got)
	}
}
