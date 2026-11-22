package base_test

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestBaseAdapter_DefaultsMatchSpec(t *testing.T) {
	t.Parallel()
	a, err := base.NewBaseAdapter("test",
		base.WithObserver(&stubObserver{}),
		base.WithSandbox(&stubSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	if got := a.Pool().Capacity(); got != 16 {
		t.Errorf("Pool().Capacity() = %d, want 16 (4 × default conn pool 4)", got)
	}
	if got := a.HealthSnapshot().ConnPoolMax; got != 4 {
		t.Errorf("HealthSnapshot.ConnPoolMax = %d, want 4", got)
	}
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	for i := 0; i < 4; i++ {
		_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
			return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
		})
	}
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitClosed {
		t.Errorf("after 4 failures: state = %s, want closed (default threshold should be 5)", got)
	}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitOpen {
		t.Errorf("after 5 failures: state = %s, want open (default threshold should be 5)", got)
	}
	time.Sleep(10 * time.Millisecond)
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitOpen {
		t.Errorf("breaker flipped early: state = %s, want still open (default cooldown 30s)", got)
	}
}
