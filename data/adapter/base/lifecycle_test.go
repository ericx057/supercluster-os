package base_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func newTestAdapter(t *testing.T, opts ...base.Option) (*base.BaseAdapter, *stubObserver, *stubSandbox) {
	t.Helper()
	obs := &stubObserver{}
	sb := &stubSandbox{}
	allOpts := append([]base.Option{
		base.WithObserver(obs),
		base.WithSandbox(sb),
		base.WithConnPoolSize(2),
	}, opts...)
	a, err := base.NewBaseAdapter("test", allOpts...)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return a, obs, sb
}

func TestBaseAdapter_QueryLifecycle_RecordsOpStartAndEnd(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)

	var innerCalled int32
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		atomic.AddInt32(&innerCalled, 1)
		if got := len(obs.snapshotOps()); got < 1 {
			t.Errorf("op_start not recorded before inner fn: ops=%d", got)
		}
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}
	if got := atomic.LoadInt32(&innerCalled); got != 1 {
		t.Fatalf("inner fn called %d times, want 1", got)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops recorded = %d, want 2 (start + end)", len(ops))
	}
	if ops[0].Phase != base.OpPhaseStart {
		t.Errorf("first op phase = %s, want start", ops[0].Phase)
	}
	if ops[1].Phase != base.OpPhaseEnd {
		t.Errorf("second op phase = %s, want end", ops[1].Phase)
	}
	if ops[1].Code != core.OK {
		t.Errorf("end op code = %s, want OK", ops[1].Code)
	}
	spans, ends := obs.snapshotSpans()
	if len(spans) != 1 || ends != 1 {
		t.Errorf("span lifecycle: spans=%d ends=%d, want 1/1", len(spans), ends)
	}
}

func TestBaseAdapter_QueryLifecycle_RecordsEventsEvenOnPanic(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)

	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		panic("inner exploded")
	})
	if err == nil {
		t.Fatal("WrapQuery returned nil, expected INTERNAL_ERROR")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is not *core.Error: %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("code = %s, want INTERNAL_ERROR", ce.Code)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops recorded = %d, want 2 (start + end)", len(ops))
	}
	if ops[1].Phase != base.OpPhaseEnd || ops[1].Code != core.INTERNAL_ERROR {
		t.Errorf("end op = %+v, want phase=end code=INTERNAL_ERROR", ops[1])
	}
	_, ends := obs.snapshotSpans()
	if ends != 1 {
		t.Errorf("span never closed on panic: ends=%d, want 1", ends)
	}
}

func TestBaseAdapter_MutateLifecycle_RecordsOpStartAndEnd(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)

	m := core.Mutation{
		Source:         "src",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "k1",
	}
	_, err := a.WrapMutate(context.Background(), m, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapMutate: %v", err)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops recorded = %d, want 2", len(ops))
	}
	if ops[0].Operation != "insert" {
		t.Errorf("start op.Operation = %q, want insert", ops[0].Operation)
	}
}

func TestSandbox_BudgetExceededMapsToBudgetExceededError(t *testing.T) {
	t.Parallel()
	a, _, sb := newTestAdapter(t)
	sb.setBudgetExceeded(true)

	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		t.Fatal("inner fn should not run when budget exceeded")
		return core.Result{}, nil
	})
	if err == nil {
		t.Fatal("WrapQuery returned nil, expected ADAPTER_BUDGET_EXCEEDED")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is not *core.Error: %T", err)
	}
	if ce.Code != core.ADAPTER_BUDGET_EXCEEDED {
		t.Errorf("code = %s, want ADAPTER_BUDGET_EXCEEDED", ce.Code)
	}
}

func TestBaseAdapter_LogDoesNotIncludeQueryPayload(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)

	const secret = "alice@example.com"
	q := core.Query{
		Source:    "src",
		Operation: core.OperationSelect,
		Target:    "tbl",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "email",
			Values: []core.FilterValue{core.NewStringFilterValue(secret)},
		}},
	}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}

	for _, l := range obs.snapshotLogs() {
		if strings.Contains(l.msg, secret) {
			t.Errorf("log message leaked raw value: %q", l.msg)
		}
		for k, v := range l.attrs {
			if strings.Contains(k, secret) || strings.Contains(v, secret) {
				t.Errorf("log attr %q=%q leaked raw value", k, v)
			}
		}
	}
	for _, op := range obs.snapshotOps() {
		for k, v := range op.Attrs {
			if strings.Contains(k, secret) || strings.Contains(v, secret) {
				t.Errorf("op attr %q=%q leaked raw value", k, v)
			}
		}
	}
	spans, _ := obs.snapshotSpans()
	for _, s := range spans {
		for k, v := range s.attrs {
			if strings.Contains(k, secret) || strings.Contains(v, secret) {
				t.Errorf("span attr %q=%q leaked raw value", k, v)
			}
		}
	}
}

func TestBaseAdapter_LogIncludesMetadata(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)

	m := core.Mutation{
		Source:         "src",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "key-123",
	}
	_, err := a.WrapMutate(context.Background(), m, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapMutate: %v", err)
	}
	ops := obs.snapshotOps()
	if len(ops) < 1 {
		t.Fatal("no ops recorded")
	}
	got := ops[0].Attrs
	if got["target"] != "tbl" {
		t.Errorf("attr target = %q, want tbl", got["target"])
	}
	if got["idempotency_key"] != "key-123" {
		t.Errorf("attr idempotency_key = %q, want key-123", got["idempotency_key"])
	}
	if got["operation"] != "insert" {
		t.Errorf("attr operation = %q, want insert", got["operation"])
	}
}

func TestBaseAdapter_PassesThroughResultOnSuccess(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	want := core.Result{ResultID: "rid-1", AdapterID: "test", RowCount: 7}
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	got, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return want, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}
	if got.ResultID != want.ResultID || got.AdapterID != want.AdapterID || got.RowCount != want.RowCount {
		t.Errorf("Result = %+v, want %+v", got, want)
	}
}

func TestBaseAdapter_InnerErrorRoundTripsUnchanged(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	inner := core.New(core.PERMISSION_DENIED, "denied")
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, inner
	})
	if !errors.Is(err, inner) {
		t.Errorf("inner *core.Error not preserved: got %v", err)
	}
}

func TestBaseAdapter_ConcurrentSafety(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t,
		base.WithConnPoolSize(64),
		base.WithBreakerThreshold(1000),
	)
	const N = 1000
	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
			_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
				return core.Result{}, nil
			})
		}()
	}
	wg.Wait()
	ops := obs.snapshotOps()
	if want := 2 * N; len(ops) != want {
		t.Fatalf("ops recorded = %d, want %d", len(ops), want)
	}
}

func TestBaseAdapter_NewRejectsEmptyAdapterID(t *testing.T) {
	t.Parallel()
	_, err := base.NewBaseAdapter("",
		base.WithObserver(&stubObserver{}),
		base.WithSandbox(&stubSandbox{}),
	)
	if err == nil {
		t.Fatal("NewBaseAdapter('') returned nil error")
	}
}

func TestBaseAdapter_NewRequiresObserverAndSandbox(t *testing.T) {
	t.Parallel()
	if _, err := base.NewBaseAdapter("a"); err == nil {
		t.Errorf("NewBaseAdapter missing observer+sandbox returned nil")
	}
	if _, err := base.NewBaseAdapter("a", base.WithObserver(&stubObserver{})); err == nil {
		t.Errorf("NewBaseAdapter missing sandbox returned nil")
	}
	if _, err := base.NewBaseAdapter("a", base.WithSandbox(&stubSandbox{})); err == nil {
		t.Errorf("NewBaseAdapter missing observer returned nil")
	}
}

func TestBaseAdapter_RecordsLatencyOnSuccess(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		time.Sleep(time.Millisecond)
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops = %d, want 2", len(ops))
	}
	if ops[1].Duration <= 0 {
		t.Errorf("end op duration = %s, want >0", ops[1].Duration)
	}
}
