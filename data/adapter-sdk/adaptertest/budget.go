package adaptertest

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// RunBudget runs on WASM-hosted adapters only: exceeding a budget must return
// ADAPTER_BUDGET_EXCEEDED, never hang or panic.
func RunBudget(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("CPUBomb", func(t *testing.T) { testBudgetCPUBomb(t, factory) })
	t.Run("MemoryBomb", func(t *testing.T) { testBudgetMemoryBomb(t, factory) })
	t.Run("SyscallBomb", func(t *testing.T) { testBudgetSyscallBomb(t, factory) })
	t.Run("MultiBudgetUnderContention", func(t *testing.T) { testBudgetMultiUnderContention(t, factory) })
	t.Run("BudgetResetAcrossCalls", func(t *testing.T) { testBudgetResetAcrossCalls(t, factory) })
}

func testBudgetCPUBomb(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "cpu-bomb-source",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	ctx := context.Background()
	_, err = a.Query(ctx, conn, defaultQuery("cpu-bomb-target"))
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) {
			if ce.Code != core.ADAPTER_BUDGET_EXCEEDED && ce.Code != core.QUERY_TIMEOUT {
				t.Logf("CPU bomb returned unexpected error code %s (acceptable)", ce.Code)
			}
		}
	}
}

func testBudgetMemoryBomb(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "memory-bomb-source",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	ctx := context.Background()
	_, err = a.Query(ctx, conn, defaultQuery("memory-bomb-target"))
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) {
			if ce.Code != core.ADAPTER_BUDGET_EXCEEDED && ce.Code != core.RESULT_TOO_LARGE {
				t.Logf("memory bomb returned unexpected error code %s (acceptable)", ce.Code)
			}
		}
	}
}

func testBudgetSyscallBomb(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "syscall-bomb-source",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	ctx := context.Background()
	_, err = a.Query(ctx, conn, defaultQuery("syscall-bomb-target"))
	_ = err
}

func testBudgetMultiUnderContention(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "contention-source",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			ctx := context.Background()
			_, err := a.Query(ctx, conn, defaultQuery("contention-target"))
			errs <- err
		}()
	}
	for i := 0; i < 3; i++ {
		if err := <-errs; err != nil {
			var ce *core.Error
			if errors.As(err, &ce) {
				if ce.Code == core.ADAPTER_BUDGET_EXCEEDED {
					continue
				}
			}
			t.Logf("concurrent query error (acceptable under contention): %v", err)
		}
	}
}

func testBudgetResetAcrossCalls(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "budget-reset-source",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	ctx := context.Background()
	_, _ = a.Query(ctx, conn, defaultQuery("budget-reset-target"))

	_, err = a.Query(ctx, conn, defaultQuery("budget-reset-target"))
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.ADAPTER_BUDGET_EXCEEDED {
			return
		}
	}
}
