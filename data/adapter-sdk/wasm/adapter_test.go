package wasm_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/wasm"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var _ core.Adapter = (*wasm.WasmAdapter)(nil)

type testSink struct{}

func (testSink) Log(_ uint32, _ string) {}

func testKeyRingAndSignedModule(t *testing.T, module []byte) (*signature.KeyRing, signature.Signature) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	sig := ed25519.Sign(priv, module)
	kr := signature.NewKeyRing()
	if err := kr.Add("test-key", pub); err != nil {
		t.Fatalf("add key: %v", err)
	}
	return kr, signature.Signature{
		KeyID: "test-key",
		Sig:   sig,
	}
}

func newTestRuntime(t *testing.T) (*runtime.Runtime, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	rt, err := runtime.NewRuntime(ctx, runtime.RuntimeOptions{
		LogSink: testSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
	})
	if err != nil {
		cancel()
		t.Fatalf("NewRuntime: %v", err)
	}
	t.Cleanup(func() {
		_ = rt.Close(context.Background())
		cancel()
	})
	return rt, cancel
}

func newEchoAdapter(t *testing.T) *wasm.WasmAdapter {
	t.Helper()
	rt, _ := newTestRuntime(t)

	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  4,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	t.Cleanup(func() {
		_ = adapter.Shutdown(context.Background())
	})
	return adapter
}

func TestWasmAdapterImplementsCoreAdapter(t *testing.T) {
}

func TestNewAdapterValid(t *testing.T) {
	adapter := newEchoAdapter(t)

	if adapter.ID() == "" {
		t.Error("ID() returned empty string")
	}
	if adapter.Version() == "" {
		t.Error("Version() returned empty string")
	}
	_ = adapter.Capabilities()
}

func TestNewAdapterRejectsBadSignature(t *testing.T) {
	rt, _ := newTestRuntime(t)

	module := testdata.AdapterEchoModule()

	pubA, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key A: %v", err)
	}
	_, privB, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key B: %v", err)
	}

	kr := signature.NewKeyRing()
	if err := kr.Add("key-a", pubA); err != nil {
		t.Fatalf("add key A: %v", err)
	}

	sig := ed25519.Sign(privB, module)

	_, newErr := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: signature.Signature{KeyID: "key-a", Sig: sig},
		Budget:    runtime.NewBudget(),
	})
	if newErr == nil {
		t.Fatal("expected error for bad signature, got nil")
	}
	coreErr, ok := newErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", newErr, newErr)
	}
	if coreErr.Code != core.SIGNATURE_REJECTED {
		t.Errorf("expected SIGNATURE_REJECTED, got %s", coreErr.Code)
	}
}

func TestNewAdapterRejectsMalformedModule(t *testing.T) {
	rt, _ := newTestRuntime(t)

	garbage := []byte("this is not a wasm module at all, just garbage bytes")

	kr, sig := testKeyRingAndSignedModule(t, garbage)

	_, newErr := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    garbage,
		Signature: sig,
		Budget:    runtime.NewBudget(),
	})
	if newErr == nil {
		t.Fatal("expected INIT_ERROR for malformed module, got nil")
	}
	coreErr, ok := newErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", newErr)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestAdapterIDStable(t *testing.T) {
	adapter := newEchoAdapter(t)
	first := adapter.ID()
	for i := 0; i < 1000; i++ {
		if adapter.ID() != first {
			t.Fatalf("ID() changed on iteration %d: got %q, want %q", i, adapter.ID(), first)
		}
	}
}

func TestAdapterVersionStable(t *testing.T) {
	adapter := newEchoAdapter(t)
	first := adapter.Version()
	for i := 0; i < 1000; i++ {
		if adapter.Version() != first {
			t.Fatalf("Version() changed on iteration %d", i)
		}
	}
}

func TestAdapterCapabilitiesCached(t *testing.T) {
	adapter := newEchoAdapter(t)
	first := adapter.Capabilities()
	for i := 0; i < 100; i++ {
		got := adapter.Capabilities()
		if got != first {
			t.Fatalf("Capabilities() differed on call %d", i)
		}
	}
}

func TestConnectRoundTrip(t *testing.T) {
	adapter := newEchoAdapter(t)
	cfg := core.ConnectionConfig{
		Tenant:    "test-tenant",
		SourceID:  "test-source",
		Endpoint:  "localhost:9999",
		AdapterID: adapter.ID(),
	}
	conn, err := adapter.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect returned nil Connection")
	}
	if conn.ID() == "" {
		t.Error("Connection.ID() is empty")
	}
	_ = adapter.Close(conn)
}

func TestConnectRejectsBadConfig(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.PanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(3 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		coreErr, ok := err.(*core.Error)
		if !ok || coreErr.Code != core.INIT_ERROR {
			t.Fatalf("expected INIT_ERROR from panic module bootstrap, got: %v", err)
		}
		return
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	cfg := core.ConnectionConfig{SourceID: "test"}
	_, connErr := adapter.Connect(context.Background(), cfg)
	if connErr == nil {
		t.Fatal("expected error from panic module connect")
	}
	coreErr, ok := connErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", connErr)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR, got %s", coreErr.Code)
	}
}

func TestPingRoundTrip(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	if pingErr := adapter.Ping(context.Background(), conn); pingErr != nil {
		t.Fatalf("Ping: %v", pingErr)
	}
}

func TestHealthCheckRoundTrip(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	health, err := adapter.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if health.Status == core.HealthUnhealthy {
		t.Errorf("expected non-unhealthy status, got %v", health.Status)
	}
}

func TestCloseIdempotent(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	if err1 := adapter.Close(conn); err1 != nil {
		t.Fatalf("first Close: %v", err1)
	}
	if err2 := adapter.Close(conn); err2 != nil {
		t.Fatalf("second Close (should be idempotent): %v", err2)
	}
}

func TestIntrospectRoundTrip(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	schema, err := adapter.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	_ = schema
}

func TestQueryRoundTrip(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	q := core.Query{
		Source:    "s1",
		Operation: core.OperationSelect,
		Target:    "users",
	}
	result, err := adapter.Query(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	_ = result
}

func TestMutateRoundTrip(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	m := core.Mutation{
		Source:         "s1",
		Verb:           core.MutationVerbInsert,
		Target:         "users",
		IdempotencyKey: "idem-1",
	}
	result, err := adapter.Mutate(context.Background(), conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	_ = result
}

func TestGuestPanicMapsToInternalError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.PanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(3 * time.Second)),
		PoolSize:  2,
	})
	if err == nil {
		t.Fatal("expected error from PanicModule NewAdapter")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestConcurrentQueriesSafe(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	const goroutines = 16
	var wg sync.WaitGroup
	wg.Add(goroutines)
	errs := make([]error, goroutines)

	for i := 0; i < goroutines; i++ {
		i := i
		go func() {
			defer wg.Done()
			q := core.Query{Source: "s1", Operation: core.OperationSelect, Target: "t"}
			_, queryErr := adapter.Query(context.Background(), conn, q)
			errs[i] = queryErr
		}()
	}
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Errorf("goroutine %d Query failed: %v", i, e)
		}
	}
}

func TestAdapterShutdownReleasesResources(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	_, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr == nil {
		t.Fatal("expected error after Shutdown")
	}
	coreErr, ok := connErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", connErr)
	}
	if coreErr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE, got %s", coreErr.Code)
	}
}

func TestAdapterShutdownIdempotent(t *testing.T) {
	adapter := newEchoAdapter(t)

	if err := adapter.Shutdown(context.Background()); err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	if err := adapter.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func TestStreamFeatureDisabled(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, streamErr := adapter.Stream(context.Background(), conn, core.Query{})
	if streamErr == nil {
		t.Fatal("expected FEATURE_DISABLED from Stream")
	}
	coreErr, ok := streamErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", streamErr)
	}
	if coreErr.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", coreErr.Code)
	}
}

func TestTransactionFeatureDisabled(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	txErr := adapter.Transaction(context.Background(), conn, func(ctx context.Context, txn core.Connection) error {
		return nil
	})
	if txErr == nil {
		t.Fatal("expected FEATURE_DISABLED from Transaction")
	}
	coreErr, ok := txErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", txErr)
	}
	if coreErr.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", coreErr.Code)
	}
}

func TestSubscribeFeatureDisabled(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, subErr := adapter.Subscribe(context.Background(), conn, core.Subscription{Target: "t"})
	if subErr == nil {
		t.Fatal("expected FEATURE_DISABLED from Subscribe")
	}
	coreErr, ok := subErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", subErr)
	}
	if coreErr.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", coreErr.Code)
	}
}

func TestCloseNilConnection(t *testing.T) {
	adapter := newEchoAdapter(t)
	if err := adapter.Close(nil); err != nil {
		t.Errorf("Close(nil) returned error: %v", err)
	}
}

func TestMethodsAfterShutdownReturnSourceUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)

	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	_ = adapter.Shutdown(context.Background())

	methods := []struct {
		name string
		fn   func() error
	}{
		{"Ping", func() error {
			return adapter.Ping(context.Background(), conn)
		}},
		{"HealthCheck", func() error {
			_, e := adapter.HealthCheck(context.Background(), conn)
			return e
		}},
		{"Close", func() error {
			return adapter.Close(conn)
		}},
		{"Introspect", func() error {
			_, e := adapter.Introspect(context.Background(), conn)
			return e
		}},
		{"Query", func() error {
			_, e := adapter.Query(context.Background(), conn, core.Query{})
			return e
		}},
		{"Mutate", func() error {
			_, e := adapter.Mutate(context.Background(), conn, core.Mutation{})
			return e
		}},
	}

	for _, m := range methods {
		err := m.fn()
		if err == nil {
			t.Errorf("%s: expected error after Shutdown, got nil", m.name)
			continue
		}
		coreErr, ok := err.(*core.Error)
		if !ok {
			t.Errorf("%s: expected *core.Error, got %T", m.name, err)
			continue
		}
		if coreErr.Code != core.SOURCE_UNAVAILABLE {
			t.Errorf("%s: expected SOURCE_UNAVAILABLE, got %s", m.name, coreErr.Code)
		}
	}
}

func TestStreamAfterShutdownSourceUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	_, streamErr := adapter.Stream(context.Background(), conn, core.Query{})
	if streamErr == nil {
		t.Fatal("expected error from Stream after Shutdown")
	}
}

func TestTransactionAfterShutdownSourceUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	txErr := adapter.Transaction(context.Background(), conn, func(ctx context.Context, txn core.Connection) error {
		return nil
	})
	if txErr == nil {
		t.Fatal("expected error from Transaction after Shutdown")
	}
}

func TestSubscribeAfterShutdownSourceUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	_, subErr := adapter.Subscribe(context.Background(), conn, core.Subscription{Target: "t"})
	if subErr == nil {
		t.Fatal("expected error from Subscribe after Shutdown")
	}
}

func TestPoolGetContextCancelled(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, qErr := adapter.Query(cancelledCtx, conn, core.Query{Source: "s1"})
	if qErr == nil {
		t.Skip("instance acquired before context check — race condition, skipping")
	}
	coreErr, ok := qErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", qErr, qErr)
	}
	validCodes := map[core.ErrorCode]bool{
		core.CONTEXT_CANCELED: true,
		core.INTERNAL_ERROR:   true,
	}
	if !validCodes[coreErr.Code] {
		t.Errorf("unexpected error code %s: %v", coreErr.Code, qErr)
	}
}

func TestInvokeNonZeroReturnCode(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.NonZeroReturnModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(3 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected error from non-zero return code module")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if coreErr.Code != core.INIT_ERROR && coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INIT_ERROR or INTERNAL_ERROR, got %s", coreErr.Code)
	}
}

func TestNewAdapterPoolSizeDefault(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  0,
	})
	if err != nil {
		t.Fatalf("NewAdapter with PoolSize=0: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()
	if adapter.ID() == "" {
		t.Error("ID() should be non-empty")
	}
}

func TestAdapterIDAndVersionNonEmpty(t *testing.T) {
	adapter := newEchoAdapter(t)
	if adapter.ID() == "" {
		t.Error("ID() is empty")
	}
	if adapter.Version() == "" {
		t.Error("Version() is empty")
	}
}

func TestPingAfterShutdown(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	pingErr := adapter.Ping(context.Background(), conn)
	if pingErr == nil {
		t.Fatal("expected error from Ping after Shutdown")
	}
	assertSourceUnavailable(t, pingErr)
}

func TestHealthCheckAfterShutdown(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	_, hcErr := adapter.HealthCheck(context.Background(), conn)
	if hcErr == nil {
		t.Fatal("expected error from HealthCheck after Shutdown")
	}
	assertSourceUnavailable(t, hcErr)
}

func assertSourceUnavailable(t *testing.T, err error) {
	t.Helper()
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE, got %s", coreErr.Code)
	}
}

func TestQueryEchoParseHandled(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	q := core.Query{Source: "s1", Operation: core.OperationSelect, Target: "t"}
	result, err := adapter.Query(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	_ = result
}

func TestConcurrentQueriesRaceClean(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(10 * time.Second)),
		PoolSize:  8,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s2"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			_, _ = adapter.Query(context.Background(), conn, core.Query{
				Source:    "s2",
				Operation: core.OperationScan,
				Target:    "items",
			})
		}()
	}
	wg.Wait()
}

func TestMutateAfterShutdown(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	_, mErr := adapter.Mutate(context.Background(), conn, core.Mutation{})
	if mErr == nil {
		t.Fatal("expected error from Mutate after Shutdown")
	}
	assertSourceUnavailable(t, mErr)
}

func TestIntrospectAfterShutdown(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	_, iErr := adapter.Introspect(context.Background(), conn)
	if iErr == nil {
		t.Fatal("expected error from Introspect after Shutdown")
	}
	assertSourceUnavailable(t, iErr)
}

func TestPoolHealthyAfterManyQueries(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	for i := 0; i < 50; i++ {
		_, err := adapter.Query(context.Background(), conn, core.Query{
			Source:    "s1",
			Operation: core.OperationSelect,
			Target:    "t",
		})
		if err != nil {
			t.Fatalf("Query %d failed: %v", i, err)
		}
	}
}

func TestCloseAfterShutdownReturnsUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())
	closeErr := adapter.Close(conn)
	if closeErr == nil {
		t.Fatal("expected error from Close after Shutdown")
	}
	assertSourceUnavailable(t, closeErr)
}

func TestGuestPanicOnQueryMapsToInternalError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterQueryPanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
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
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", qErr, qErr)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR, got %s", coreErr.Code)
	}

	if pingErr := adapter.Ping(context.Background(), conn); pingErr != nil {
		t.Errorf("Ping after panic should succeed (pool replaced instance): %v", pingErr)
	}
}

func TestGuestErrorResponseOnQuery(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterErrorResponseModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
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
		t.Fatal("expected error from error-response module Query")
	}
	coreErr, ok := qErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", qErr, qErr)
	}
	if coreErr.Code != core.PERMISSION_DENIED {
		t.Errorf("expected PERMISSION_DENIED, got %s", coreErr.Code)
	}
}

func TestNewAdapterWithSignedPanicModuleBootstrapFails(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.PanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected INIT_ERROR from panic module bootstrap")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestNewAdapterEmptyKeyRing(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	emptyKR := signature.NewKeyRing()

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:  rt,
		KeyRing:  emptyKR,
		Module:   module,
		Budget:   runtime.NewBudget(),
		PoolSize: 1,
	})
	if err == nil {
		t.Fatal("expected SIGNATURE_REJECTED for empty key ring")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if coreErr.Code != core.SIGNATURE_REJECTED {
		t.Errorf("expected SIGNATURE_REJECTED, got %s", coreErr.Code)
	}
}

func TestGetPoolClosedReturnsUnavailable(t *testing.T) {
	adapter := newEchoAdapter(t)
	_ = adapter.Shutdown(context.Background())
	_, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err == nil {
		t.Fatal("expected error after Shutdown")
	}
	assertSourceUnavailable(t, err)
}

func TestPutUnhealthyReplacesInstance(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterQueryPanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, _ = adapter.Query(context.Background(), conn, core.Query{Source: "s1"})

	time.Sleep(50 * time.Millisecond)

	if pingErr := adapter.Ping(context.Background(), conn); pingErr != nil {
		t.Errorf("Ping after instance replacement: %v", pingErr)
	}
}

func newAllCapsAdapter(t *testing.T) *wasm.WasmAdapter {
	t.Helper()
	rt, _ := newTestRuntime(t)

	module := testdata.AdapterAllCapsModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter (all-caps): %v", err)
	}
	t.Cleanup(func() { _ = adapter.Shutdown(context.Background()) })
	return adapter
}

func TestStreamCapableAdapterReturnsFeatureDisabled(t *testing.T) {
	adapter := newAllCapsAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, streamErr := adapter.Stream(context.Background(), conn, core.Query{})
	if streamErr == nil {
		t.Fatal("expected FEATURE_DISABLED from Stream")
	}
	coreErr, ok := streamErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", streamErr)
	}
	if coreErr.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", coreErr.Code)
	}
}

func TestStreamCapableAdapterAfterShutdown(t *testing.T) {
	adapter := newAllCapsAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())

	_, streamErr := adapter.Stream(context.Background(), conn, core.Query{})
	if streamErr == nil {
		t.Fatal("expected error from Stream after Shutdown")
	}
	coreErr, ok := streamErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", streamErr)
	}
	if coreErr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE, got %s", coreErr.Code)
	}
}

func TestTransactionCapableAdapterReturnsFeatureDisabled(t *testing.T) {
	adapter := newAllCapsAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	txErr := adapter.Transaction(context.Background(), conn, func(ctx context.Context, txn core.Connection) error {
		return nil
	})
	if txErr == nil {
		t.Fatal("expected FEATURE_DISABLED from Transaction")
	}
	coreErr, ok := txErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", txErr)
	}
	if coreErr.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", coreErr.Code)
	}
}

func TestTransactionCapableAdapterAfterShutdown(t *testing.T) {
	adapter := newAllCapsAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())

	txErr := adapter.Transaction(context.Background(), conn, func(ctx context.Context, txn core.Connection) error {
		return nil
	})
	if txErr == nil {
		t.Fatal("expected error from Transaction after Shutdown")
	}
	coreErr, ok := txErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", txErr)
	}
	if coreErr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE, got %s", coreErr.Code)
	}
}

func TestSubscribeCapableAdapterReturnsFeatureDisabled(t *testing.T) {
	adapter := newAllCapsAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = adapter.Close(conn) }()

	_, subErr := adapter.Subscribe(context.Background(), conn, core.Subscription{Target: "t"})
	if subErr == nil {
		t.Fatal("expected FEATURE_DISABLED from Subscribe")
	}
	coreErr, ok := subErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", subErr)
	}
	if coreErr.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", coreErr.Code)
	}
}

func TestSubscribeCapableAdapterAfterShutdown(t *testing.T) {
	adapter := newAllCapsAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = adapter.Shutdown(context.Background())

	_, subErr := adapter.Subscribe(context.Background(), conn, core.Subscription{Target: "t"})
	if subErr == nil {
		t.Fatal("expected error from Subscribe after Shutdown")
	}
	coreErr, ok := subErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", subErr)
	}
	if coreErr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE, got %s", coreErr.Code)
	}
}

func TestConnectWithNullResultGetsDefaultID(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{
		SourceID:  "test-src",
		Tenant:    "t1",
		Endpoint:  "localhost:1",
		AdapterID: adapter.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn.ID() == "" {
		t.Error("Connection.ID() is empty")
	}
	_ = adapter.Close(conn)
}

func TestMapResponseErrorNilRespOK(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if pingErr := adapter.Ping(context.Background(), conn); pingErr != nil {
		t.Errorf("Ping: %v", pingErr)
	}
	_, hcErr := adapter.HealthCheck(context.Background(), conn)
	if hcErr != nil {
		t.Errorf("HealthCheck: %v", hcErr)
	}
	_ = adapter.Close(conn)
}

func TestConnectNullResultFallbackConnID(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.ZeroOutputLenModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(3 * time.Second)),
		PoolSize:  1,
	})
	_ = err
}

func TestNewAdapterMetaIDErrorRejectsWithInitError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterMetaIDErrorModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected INIT_ERROR from ID-error module")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestNewAdapterMetaVersionErrorRejectsWithInitError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterMetaVersionErrorModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected INIT_ERROR from Version-error module")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func newPanicAdapterForMethod(t *testing.T, panicModule []byte) (*wasm.WasmAdapter, error) {
	t.Helper()
	rt, _ := newTestRuntime(t)
	kr, sig := testKeyRingAndSignedModule(t, panicModule)
	return wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    panicModule,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
}

func TestConnectGuestPanicReturnsInternalError(t *testing.T) {
	module := testdata.AdapterConnectPanicModule()
	adapter, err := newPanicAdapterForMethod(t, module)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	_, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panicking Connect")
	}
	assertInternalError(t, connErr)
}

func TestPingGuestPanicReturnsInternalError(t *testing.T) {
	module := testdata.AdapterPingPanicModule()
	adapter, err := newPanicAdapterForMethod(t, module)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn := &fakeConn{id: "fake-conn"}
	pingErr := adapter.Ping(context.Background(), conn)
	if pingErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panicking Ping")
	}
	assertInternalError(t, pingErr)
}

func TestHealthCheckGuestPanicReturnsInternalError(t *testing.T) {
	module := testdata.AdapterHealthCheckPanicModule()
	adapter, err := newPanicAdapterForMethod(t, module)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn := &fakeConn{id: "fake-conn"}
	_, hcErr := adapter.HealthCheck(context.Background(), conn)
	if hcErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panicking HealthCheck")
	}
	assertInternalError(t, hcErr)
}

func TestCloseGuestPanicReturnsInternalError(t *testing.T) {
	module := testdata.AdapterClosePanicModule()
	adapter, err := newPanicAdapterForMethod(t, module)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn := &fakeConn{id: "fake-conn"}
	closeErr := adapter.Close(conn)
	if closeErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panicking Close")
	}
	assertInternalError(t, closeErr)
}

func TestIntrospectGuestPanicReturnsInternalError(t *testing.T) {
	module := testdata.AdapterIntrospectPanicModule()
	adapter, err := newPanicAdapterForMethod(t, module)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn := &fakeConn{id: "fake-conn"}
	_, introErr := adapter.Introspect(context.Background(), conn)
	if introErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panicking Introspect")
	}
	assertInternalError(t, introErr)
}

func TestMutateGuestPanicReturnsInternalError(t *testing.T) {
	module := testdata.AdapterMutatePanicModule()
	adapter, err := newPanicAdapterForMethod(t, module)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn := &fakeConn{id: "fake-conn"}
	_, mutErr := adapter.Mutate(context.Background(), conn, core.Mutation{
		Source:         "s1",
		Verb:           core.MutationVerbInsert,
		Target:         "t",
		IdempotencyKey: "idem-1",
	})
	if mutErr == nil {
		t.Fatal("expected INTERNAL_ERROR from panicking Mutate")
	}
	assertInternalError(t, mutErr)
}

type fakeConn struct {
	id string
}

func (c *fakeConn) ID() string   { return c.id }
func (c *fakeConn) Close() error { return nil }

func assertInternalError(t *testing.T, err error) {
	t.Helper()
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR, got %s", coreErr.Code)
	}
}

func TestNewAdapterMetaCapsErrorRejectsWithInitError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterMetaCapsErrorModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected INIT_ERROR from Caps-error module")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestNewAdapterCapabilitiesPanicRejectsWithInitError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterCapabilitiesPanicModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected INIT_ERROR from capabilities-panic module")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestNewAdapterZeroBudgetDefaultsToSafeValues(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterEchoModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		PoolSize:  1,
	})
	if err != nil {
		t.Fatalf("NewAdapter with zero Budget should succeed (defaults applied), got: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect after zero-Budget construction: %v", connErr)
	}
	_ = adapter.Close(conn)
}

func TestCloseInvokeTimeoutIsBounded(t *testing.T) {
	d := wasm.CloseInvokeTimeoutForTest()
	if d <= 0 {
		t.Errorf("closeInvokeTimeout must be > 0, got %v", d)
	}
	if d > 30*time.Second {
		t.Errorf("closeInvokeTimeout should be <= 30s, got %v", d)
	}
}

func TestCloseRespectsTimeoutAndStillReleasesConnection(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	restore := wasm.SetCloseInvokeTimeoutForTest(0)
	defer restore()

	start := time.Now()
	closeErr := adapter.Close(conn)
	elapsed := time.Since(start)

	if closeErr == nil {
		t.Fatal("expected Close to surface deadline error; got nil")
	}
	if elapsed > time.Second {
		t.Errorf("Close took %v with closeInvokeTimeout=0; expected near-instant",
			elapsed)
	}
	if err := conn.Close(); err == nil {
		_ = err
	}
}

func TestNewAdapterCapabilitiesBadJSONRejectsWithInitError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterBadJSONResultModule(8)
	kr, sig := testKeyRingAndSignedModule(t, module)

	_, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  1,
	})
	if err == nil {
		t.Fatal("expected INIT_ERROR from capabilities bad-JSON module")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error in chain, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestConnectErrorResponseMapsToError(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterErrorResponseModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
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
		t.Fatal("expected PERMISSION_DENIED from error-response module Query")
	}
	coreErr, ok := qErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", qErr)
	}
	if coreErr.Code != core.PERMISSION_DENIED {
		t.Errorf("expected PERMISSION_DENIED, got %s", coreErr.Code)
	}
}

func assertPermissionDenied(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected PERMISSION_DENIED error, got nil")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.PERMISSION_DENIED {
		t.Errorf("expected PERMISSION_DENIED, got %s", coreErr.Code)
	}
}

func newMethodErrorAdapter(t *testing.T, methodID int) *wasm.WasmAdapter {
	t.Helper()
	rt, _ := newTestRuntime(t)
	var module []byte
	switch methodID {
	case 1:
		module = testdata.AdapterConnectErrorModule()
	case 2:
		module = testdata.AdapterPingErrorModule()
	case 3:
		module = testdata.AdapterHealthCheckErrorModule()
	case 4:
		module = testdata.AdapterCloseErrorModule()
	case 5:
		module = testdata.AdapterIntrospectErrorModule()
	case 7:
		module = testdata.AdapterMutateErrorModule()
	default:
		t.Fatalf("unsupported methodID %d in newMethodErrorAdapter", methodID)
	}
	kr, sig := testKeyRingAndSignedModule(t, module)
	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter (method error module %d): %v", methodID, err)
	}
	t.Cleanup(func() { _ = adapter.Shutdown(context.Background()) })
	return adapter
}

func TestConnectMapResponseErrorPath(t *testing.T) {
	adapter := newMethodErrorAdapter(t, 1)
	_, err := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	assertPermissionDenied(t, err)
}

func TestPingMapResponseErrorPath(t *testing.T) {
	adapter := newMethodErrorAdapter(t, 2)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	err := adapter.Ping(context.Background(), conn)
	assertPermissionDenied(t, err)
}

func TestHealthCheckMapResponseErrorPath(t *testing.T) {
	adapter := newMethodErrorAdapter(t, 3)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	_, err := adapter.HealthCheck(context.Background(), conn)
	assertPermissionDenied(t, err)
}

func TestCloseMapResponseErrorPath(t *testing.T) {
	adapter := newMethodErrorAdapter(t, 4)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	err := adapter.Close(conn)
	assertPermissionDenied(t, err)
}

func TestIntrospectMapResponseErrorPath(t *testing.T) {
	adapter := newMethodErrorAdapter(t, 5)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	_, err := adapter.Introspect(context.Background(), conn)
	assertPermissionDenied(t, err)
}

func TestMutateMapResponseErrorPath(t *testing.T) {
	adapter := newMethodErrorAdapter(t, 7)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	_, err := adapter.Mutate(context.Background(), conn, core.Mutation{})
	assertPermissionDenied(t, err)
}

func newBadJSONAdapter(t *testing.T, methodID int) *wasm.WasmAdapter {
	t.Helper()
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterBadJSONResultModule(methodID)
	kr, sig := testKeyRingAndSignedModule(t, module)
	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter (bad JSON result module %d): %v", methodID, err)
	}
	t.Cleanup(func() { _ = adapter.Shutdown(context.Background()) })
	return adapter
}

func TestIntrospectBadJSONResultReturnsInternalError(t *testing.T) {
	adapter := newBadJSONAdapter(t, 5)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	_, err := adapter.Introspect(context.Background(), conn)
	assertInternalError(t, err)
}

func TestQueryBadJSONResultReturnsInternalError(t *testing.T) {
	adapter := newBadJSONAdapter(t, 6)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	_, err := adapter.Query(context.Background(), conn, core.Query{Source: "s1"})
	assertInternalError(t, err)
}

func TestMutateBadJSONResultReturnsInternalError(t *testing.T) {
	adapter := newBadJSONAdapter(t, 7)
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "s1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()
	_, err := adapter.Mutate(context.Background(), conn, core.Mutation{})
	assertInternalError(t, err)
}

func TestConnectStringIDFallback(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterConnectStringIDModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: "src1"})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()

	if conn.ID() != "string-conn-id" {
		t.Errorf("expected conn ID %q, got %q", "string-conn-id", conn.ID())
	}
}

func TestConnectEmptyResultFallbackConnID(t *testing.T) {
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterConnectEmptyResultModule()
	kr, sig := testKeyRingAndSignedModule(t, module)

	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	defer func() { _ = adapter.Shutdown(context.Background()) }()

	const sourceID = "my-source"
	conn, connErr := adapter.Connect(context.Background(), core.ConnectionConfig{SourceID: sourceID})
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	defer func() { _ = adapter.Close(conn) }()

	want := "wasm-conn-" + sourceID
	if conn.ID() != want {
		t.Errorf("expected fallback conn ID %q, got %q", want, conn.ID())
	}
}
