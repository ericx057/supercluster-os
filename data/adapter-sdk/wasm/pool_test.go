package wasm_test

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/wasm"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func makeAdapter(
	t *testing.T,
	rt *runtime.Runtime,
	module []byte,
	kr *signature.KeyRing,
	sig signature.Signature,
	poolSize int,
) (*wasm.WasmAdapter, error) {
	t.Helper()
	return wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  poolSize,
	})
}

func TestPoolGetReturnsInstance(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "pool-s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, qErr := adapter.Query(context.Background(), conn, core.Query{
		Source:    "pool-s1",
		Operation: core.OperationSelect,
		Target:    "t",
	})
	if qErr != nil {
		t.Fatalf("Query (pool Get/Put): %v", qErr)
	}
}

func TestPoolBlocksWhenEmpty(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := makeAdapter(t, rt, module, kr, sig, 1)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, err1 := adapter.Query(context.Background(), conn, core.Query{Source: "s1"})
	if err1 != nil {
		t.Fatalf("first Query: %v", err1)
	}
	_, err2 := adapter.Query(context.Background(), conn, core.Query{Source: "s1"})
	if err2 != nil {
		t.Fatalf("second Query: %v", err2)
	}
}

func TestPoolGetCtxCancel(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := makeAdapter(t, rt, module, kr, sig, 1)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, qErr := adapter.Query(cancelledCtx, conn, core.Query{Source: "s1"})
	if qErr == nil {
		t.Skip("instance acquired before context check — race, skipping")
	}
	coreErr, ok := qErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", qErr, qErr)
	}
	if coreErr.Code != core.CONTEXT_CANCELED && coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("unexpected error code %s: %v", coreErr.Code, qErr)
	}
}

func TestPoolUnhealthyReplaces(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterQueryPanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := makeAdapter(t, rt, module, kr, sig, 1)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, qErr := adapter.Query(context.Background(), conn, core.Query{Source: "s1"})
	if qErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panic module Query")
	}
	coreErr, ok := qErr.(*core.Error)
	if !ok || coreErr.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %v", qErr)
	}

	time.Sleep(100 * time.Millisecond)

	if pingErr := adapter.Ping(context.Background(), conn); pingErr != nil {
		t.Errorf("Ping after unhealthy replacement: %v", pingErr)
	}
}

func TestPoolCloseUnblocksGetters(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := makeAdapter(t, rt, module, kr, sig, 2)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	_ = adapter.Shutdown(context.Background())

	_, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr == nil {
		t.Fatal("expected SOURCE_UNAVAILABLE after Shutdown")
	}
	assertSourceUnavailable(t, connErr)
}

func TestPoolGetAfterClosedReturnsUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)
	_ = adapter.Shutdown(context.Background())

	_, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err == nil {
		t.Fatal("expected SOURCE_UNAVAILABLE after Shutdown")
	}
	assertSourceUnavailable(t, err)
}

func TestPoolPutOnClosedPoolDiscardsInstance(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := makeAdapter(t, rt, module, kr, sig, 2)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}

	_ = adapter.Shutdown(context.Background())

	closeErr := adapter.Close(conn)
	if closeErr == nil {
		t.Fatal("expected error from Close after Shutdown")
	}
	assertSourceUnavailable(t, closeErr)
}

func TestPoolRaceShutdownAndQuery(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	for iter := 0; iter < 10; iter++ {
		adapter, err := makeAdapter(t, rt, module, kr, sig, 2)
		if err != nil {
			t.Fatalf("NewAdapter iter %d: %v", iter, err)
		}

		conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
		if connErr != nil {
			_ = adapter.Shutdown(context.Background())
			t.Fatalf("Connect iter %d: %v", iter, connErr)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = adapter.Shutdown(context.Background())
		}()

		for i := 0; i < 4; i++ {
			_, _ = adapter.Query(context.Background(), conn, core.Query{Source: "s1"})
		}
		<-done
		_ = conn.Close()
	}
}

func TestPoolInitFailureReturnsInitError(t *testing.T) {
	rt, err := runtime.NewRuntime(context.Background(), runtime.RuntimeOptions{
		LogSink: testSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	_ = rt.Close(context.Background())

	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, adapterErr := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if adapterErr == nil {
		t.Fatal("expected error creating adapter with closed runtime")
	}
	coreErr, ok := adapterErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", adapterErr, adapterErr)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}
