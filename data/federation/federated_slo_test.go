package federation

import (
	"context"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

type nopLineage struct{}

func (nopLineage) Emit(_ context.Context, _ lineage.LinkRecord) error { return nil }

type nopAudit struct{}

func (nopAudit) Append(_ context.Context, _ audit.Envelope) error { return nil }

const federatedOverheadBudget = 25 * time.Millisecond

const federatedP99Budget = 250 * time.Millisecond

type latencyAdapter struct {
	countingAdapter
	cols  []string
	rows  [][]any
	delay time.Duration
}

func (a *latencyAdapter) Stream(_ context.Context, _ core.Connection, _ core.Query) (core.ResultStream, error) {
	time.Sleep(a.delay)
	return &fakeStream{cols: a.cols, rows: a.rows}, nil
}

func newLatencyFederator(t *testing.T, delay time.Duration) *Federator {
	t.Helper()
	gate, svc := buildGate(t, allowYAML)
	cat := newTestCatalog(t)

	specs := map[string]struct {
		cols []string
		rows [][]any
	}{
		"zendesk":   {cols: []string{"cust_id", "id", "status"}, rows: [][]any{{"1", "t1", "open"}}},
		"gcalendar": {cols: []string{"cust_id", "ev"}, rows: [][]any{{"1", "e1"}}},
	}
	deps := mapDeps{}
	for source, s := range specs {
		deps[source] = LegDeps{
			Adapter: &latencyAdapter{cols: s.cols, rows: s.rows, delay: delay},
			Conn:    fakeConn{},
			Region:  residency.Region("us-east-1"),
			Op:      readOpFor(source),
			Caller:  readerCaller(),
			Meta:    testMeta(),
		}
	}

	return NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: nopLineage{}, Audit: nopAudit{}},
		deps,
		cat,
		DefaultBounds(),
	)
}

func sloQuery() FederatedQuery {
	return FederatedQuery{
		Targets: []Target{
			{Source: "zendesk", Object: "tickets", Predicates: eq("status", "open"), Fields: []string{"cust_id", "id"}},
			{Source: "gcalendar", Object: "events", Predicates: eq("cust_id", "1"), Fields: []string{"cust_id", "ev"}},
		},
		Links: []LinkRef{{Name: "customer"}},
	}
}

func TestFederatedP99_ConcurrentFanOutOverhead(t *testing.T) {
	if testing.Short() {
		t.Skip("federated SLO load test skipped in -short")
	}

	const (
		perLeg      = 50 * time.Millisecond
		samples     = 200
		concurrency = 16
	)

	f := newLatencyFederator(t, perLeg)

	durations := make([]time.Duration, samples)
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	for i := 0; i < samples; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			start := time.Now()
			if _, err := f.Query(context.Background(), operatorPrincipal("acme"), sloQuery()); err != nil {
				t.Errorf("query %d: %v", idx, err)
				return
			}
			durations[idx] = time.Since(start)
		}(i)
	}
	wg.Wait()

	p99 := percentileDur(durations, 0.99)

	if ceiling := perLeg + federatedOverheadBudget; p99 > ceiling {
		t.Fatalf("federated p99 %v exceeds max-leg %v + overhead budget %v = %v (fan-out not concurrent?)",
			p99, perLeg, federatedOverheadBudget, ceiling)
	}
	if p99 > federatedP99Budget {
		t.Fatalf("federated p99 %v exceeds absolute budget %v", p99, federatedP99Budget)
	}
	t.Logf("federated p99=%v (per-leg=%v, overhead budget=%v, samples=%d, concurrency=%d)",
		p99, perLeg, federatedOverheadBudget, samples, concurrency)
}

func percentileDur(ds []time.Duration, q float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
