package base_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestCircuitBreaker_OpensAfterConsecutiveFailures(t *testing.T) {
	t.Parallel()
	const threshold = 5
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(threshold),
		base.WithBreakerCooldown(time.Hour),
	)
	for i := 0; i < threshold; i++ {
		q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
		_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
			return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
		})
	}
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitOpen {
		t.Errorf("breaker state = %s, want open after %d failures", got, threshold)
	}
}

func TestCircuitBreaker_FailFastWhenOpen(t *testing.T) {
	t.Parallel()
	const threshold = 1
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(threshold),
		base.WithBreakerCooldown(time.Hour),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	if a.HealthSnapshot().CircuitState != core.CircuitOpen {
		t.Fatalf("breaker did not open after 1 failure with threshold=1")
	}
	var called int32
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		atomic.AddInt32(&called, 1)
		return core.Result{}, nil
	})
	if got := atomic.LoadInt32(&called); got != 0 {
		t.Errorf("fn was called %d times while breaker OPEN, want 0", got)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error type = %T, want *core.Error", err)
	}
	if ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("code = %s, want SOURCE_UNAVAILABLE", ce.Code)
	}
}

func TestCircuitBreaker_HalfOpenAdmitsExactlyOneRequest(t *testing.T) {
	t.Parallel()
	const cooldown = 20 * time.Millisecond
	a, _, _ := newTestAdapter(t,
		base.WithConnPoolSize(16),
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(cooldown),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})

	time.Sleep(cooldown + 10*time.Millisecond)

	const N = 16
	gate := make(chan struct{})
	var ran, rejected int32
	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
				atomic.AddInt32(&ran, 1)
				<-gate
				return core.Result{}, nil
			})
			if err != nil {
				var ce *core.Error
				if errors.As(err, &ce) && ce.Code == core.SOURCE_UNAVAILABLE {
					atomic.AddInt32(&rejected, 1)
				}
			}
		}()
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&ran)+atomic.LoadInt32(&rejected) == N {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if got := atomic.LoadInt32(&ran); got != 1 {
		t.Errorf("HALF_OPEN admitted %d requests, want exactly 1", got)
	}
	close(gate)
	wg.Wait()
	if rej := atomic.LoadInt32(&rejected); rej < N-1 {
		t.Errorf("rejected = %d, want at least %d", rej, N-1)
	}
}

func TestCircuitBreaker_RecoversToClosed(t *testing.T) {
	t.Parallel()
	const cooldown = 10 * time.Millisecond
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(cooldown),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	if a.HealthSnapshot().CircuitState != core.CircuitOpen {
		t.Fatalf("breaker did not open")
	}
	time.Sleep(cooldown + 5*time.Millisecond)
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("probe call failed: %v", err)
	}
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitClosed {
		t.Errorf("breaker = %s, want closed after HALF_OPEN success", got)
	}
}

func TestCircuitBreaker_HalfOpenFailureReopens(t *testing.T) {
	t.Parallel()
	const cooldown = 10 * time.Millisecond
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(cooldown),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	time.Sleep(cooldown + 5*time.Millisecond)
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "still down")
	})
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitOpen {
		t.Errorf("breaker = %s, want open after HALF_OPEN failure", got)
	}
}

func TestCircuitBreaker_SuccessResetsFailureCount(t *testing.T) {
	t.Parallel()
	const threshold = 3
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(threshold),
		base.WithBreakerCooldown(time.Hour),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	for i := 0; i < threshold-1; i++ {
		_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
			return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
		})
	}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	for i := 0; i < threshold-1; i++ {
		_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
			return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
		})
	}
	if got := a.HealthSnapshot().CircuitState; got == core.CircuitOpen {
		t.Errorf("breaker tripped despite success reset")
	}
}
