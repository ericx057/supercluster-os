package base_test

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestHealth_ReflectsPoolAndBreaker(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t,
		base.WithConnPoolSize(4),
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(time.Hour),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	h := a.HealthSnapshot()
	if h.ConnPoolMax != 4 {
		t.Errorf("ConnPoolMax = %d, want 4", h.ConnPoolMax)
	}
	if h.CircuitState != core.CircuitOpen {
		t.Errorf("CircuitState = %s, want open", h.CircuitState)
	}
}

func TestHealth_StatusReflectsBreakerOpen(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(time.Hour),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	h := a.HealthSnapshot()
	if h.Status != core.HealthUnhealthy {
		t.Errorf("Status = %s, want unhealthy", h.Status)
	}
}

func TestHealth_RecordsLastSuccessUnix(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	before := time.Now().Unix()
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}
	after := time.Now().Unix()
	h := a.HealthSnapshot()
	if h.LastSuccessUnix < before || h.LastSuccessUnix > after {
		t.Errorf("LastSuccessUnix = %d, want in [%d,%d]", h.LastSuccessUnix, before, after)
	}
}

func TestHealth_EWMALatencyIsPositive(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		time.Sleep(2 * time.Millisecond)
		return core.Result{}, nil
	})
	h := a.HealthSnapshot()
	if h.LatencyMs <= 0 {
		t.Errorf("LatencyMs = %v, want > 0", h.LatencyMs)
	}
}

func TestHealth_DetailIsNilByDefault(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	h := a.HealthSnapshot()
	if h.Detail != nil {
		t.Errorf("Detail = %v, want nil", h.Detail)
	}
}

func TestHealth_AdapterSuppliedDetailMerges(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	a.SetDetail(map[string]string{"replicas": "3", "version": "v1"})
	h := a.HealthSnapshot()
	if h.Detail["replicas"] != "3" || h.Detail["version"] != "v1" {
		t.Errorf("Detail = %v, want replicas=3 version=v1", h.Detail)
	}
}

func TestHealth_DegradedWhenPoolNearCapacity(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t, base.WithConnPoolSize(1))
	released := make(chan struct{})
	for i := 0; i < 4; i++ {
		go func() {
			q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
			_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
				<-released
				return core.Result{}, nil
			})
		}()
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if a.HealthSnapshot().ConnPoolUsed == 4 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	h := a.HealthSnapshot()
	if h.ConnPoolUsed != 4 {
		t.Fatalf("pool did not saturate: ConnPoolUsed=%d", h.ConnPoolUsed)
	}
	if h.Status == core.HealthHealthy {
		t.Errorf("Status = %s on saturated pool, want degraded or worse", h.Status)
	}
	close(released)
}
