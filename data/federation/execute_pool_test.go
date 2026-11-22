package federation

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/pool"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

func TestExecuteLeg_NilPoolFailsClosed(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: nil}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR || ce.Message != "leg_no_pool" {
		t.Fatalf("want INTERNAL_ERROR leg_no_pool, got %v", err)
	}
	if ad.streamCalls.Load() != 0 {
		t.Fatalf("nil pool must deny before the backend drain; streamCalls = %d", ad.streamCalls.Load())
	}
}

func TestExecuteLeg_PermitDeadlinePropagates(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	pl, err := pool.New(1)
	if err != nil {
		t.Fatal(err)
	}
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: pl}
	d := testDeps(ad)
	rel, err := pl.Acquire(context.Background(), pool.Key{Tenant: d.Meta.Tenant, Source: testLeg().Source}, testPrincipal.Class, testPrincipal.ParentWorkflow)
	if err != nil {
		t.Fatal(err)
	}
	defer rel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, gerr := executeLeg(ctx, g, testPrincipal, testLeg(), d, 100); gerr == nil {
		t.Fatal("permit exhaustion under a deadline must fail the leg closed")
	}
	if ad.streamCalls.Load() != 0 {
		t.Fatalf("backend opened despite no permit; streamCalls = %d", ad.streamCalls.Load())
	}
}

type gaugeAdapter struct {
	countingAdapter
	cur, peak atomic.Int32
}

func (a *gaugeAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	n := a.cur.Add(1)
	for {
		old := a.peak.Load()
		if n <= old || a.peak.CompareAndSwap(old, n) {
			break
		}
	}
	time.Sleep(5 * time.Millisecond)
	a.cur.Add(-1)
	return &fakeStream{
		cols: []string{"id", "email", "status"},
		rows: [][]any{{int64(1), "a@example.com", "open"}},
	}, nil
}

func TestExecuteLegs_PoolBoundsBackendConcurrency(t *testing.T) {
	ad := &gaugeAdapter{}
	gate, svc := buildGate(t, allowYAML)
	pl, err := pool.New(2)
	if err != nil {
		t.Fatal(err)
	}
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: pl}
	d := LegDeps{
		Adapter: ad,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      readOpFor("crm"),
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := ad.peak.Load(); got > 2 {
		t.Fatalf("peak concurrent drains %d exceeds pool limit 2", got)
	}
}
