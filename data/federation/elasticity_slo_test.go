package federation

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/federation/pool"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

type concurrencyProbe struct {
	live, max atomic.Int64
}

func (p *concurrencyProbe) enter() func() {
	cur := p.live.Add(1)
	for {
		prev := p.max.Load()
		if cur <= prev || p.max.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() { p.live.Add(-1) }
}

type probeBackend struct {
	stubAdapter
	probe *concurrencyProbe
}

func (a *probeBackend) Stream(ctx context.Context, c core.Connection, q core.Query) (core.ResultStream, error) {
	exit := a.probe.enter()
	defer exit()
	time.Sleep(elasticityLegWait)
	return a.stubAdapter.Stream(ctx, c, q)
}

const (
	elasticityCeiling = 6
	elasticityAgents  = 24
	elasticityQueries = 8
	elasticityLegWait = 5 * time.Millisecond
)

func buildReplicaStacks(t *testing.T, r int, probe *concurrencyProbe) []*Federator {
	t.Helper()
	gate, svc := buildGate(t, allowYAML)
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
	backend := &probeBackend{
		stubAdapter: stubAdapter{
			cols: []string{"cust_id", "id", "status"},
			rows: [][]any{{"1", "t1", "open"}, {"2", "t2", "open"}, {"3", "t3", "open"}},
		},
		probe: probe,
	}
	deps := mapDeps{"zendesk": LegDeps{
		Adapter: backend,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      readOpFor("zendesk"),
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}}

	stacks := make([]*Federator, r)
	for i := range stacks {
		permits, err := pool.New(admission.Share(elasticityCeiling, r))
		if err != nil {
			t.Fatal(err)
		}
		adm, err := admission.NewController(admission.Limits{
			DefaultAgentRPM: 1_000_000, DefaultAgentCost: 1 << 40,
			SwarmRPM: 1_000_000, DefaultBackendRPM: 1_000_000,
			CostTTL: time.Hour, ReplicaShare: r,
		}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		stacks[i] = NewFederator(
			NewPlanner(cat, DefaultBounds()),
			Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: permits},
			Provenance{Lineage: nopLineage{}, Audit: nopAudit{}},
			deps,
			cat,
			DefaultBounds(),
			WithAdmission(adm),
		)
	}
	return stacks
}

func testAgentPrincipal(a int) agent.Principal {
	return agent.Principal{
		Tenant:         "acme",
		AgentID:        fmt.Sprintf("agent-%d", a),
		ParentWorkflow: "swarm-1",
		Scope:          agent.Scope{Sources: []string{"zendesk"}},
	}
}

func uniqueQuery(a, q int) FederatedQuery {
	return FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}},
		Limit:   a*elasticityQueries + q + 10,
	}
}

func runSwarm(t *testing.T, stacks []*Federator) []time.Duration {
	t.Helper()
	var mu sync.Mutex
	var durations []time.Duration
	var wg sync.WaitGroup
	for a := 0; a < elasticityAgents; a++ {
		wg.Add(1)
		go func(a int) {
			defer wg.Done()
			p := testAgentPrincipal(a)
			for q := 0; q < elasticityQueries; q++ {
				start := time.Now()
				_, err := stacks[(a+q)%len(stacks)].Query(context.Background(), p, uniqueQuery(a, q))
				el := time.Since(start)
				if err != nil {
					continue
				}
				mu.Lock()
				durations = append(durations, el)
				mu.Unlock()
			}
		}(a)
	}
	wg.Wait()
	if len(durations) == 0 {
		t.Fatal("no queries succeeded — fixture wiring broken")
	}
	return durations
}

func TestElasticity_FootprintBoundedAt1xAnd3x(t *testing.T) {
	for _, r := range []int{1, 3} {
		probe := &concurrencyProbe{}
		stacks := buildReplicaStacks(t, r, probe)
		runSwarm(t, stacks)
		limit := int64(r * admission.Share(elasticityCeiling, r))
		if got := probe.max.Load(); got > limit {
			t.Fatalf("R=%d: max concurrent backend calls %d exceeded summed sub-ceiling %d", r, got, limit)
		}
		if int64(elasticityCeiling) < probe.max.Load() {
			t.Fatalf("R=%d: declared ceiling %d violated (max %d)", r, elasticityCeiling, probe.max.Load())
		}
		t.Logf("R=%d: max concurrent backend calls %d (ceiling %d)", r, probe.max.Load(), elasticityCeiling)
	}
}

func TestElasticity_P99HeldAt3x(t *testing.T) {
	probe := &concurrencyProbe{}
	stacks := buildReplicaStacks(t, 3, probe)
	durations := runSwarm(t, stacks)
	p99 := percentileDur(durations, 0.99)
	if p99 > federatedP99Budget {
		t.Fatalf("3x swarm p99 %v exceeds absolute budget %v", p99, federatedP99Budget)
	}
	t.Logf("3x swarm p99=%v (budget %v, samples=%d)", p99, federatedP99Budget, len(durations))
}
