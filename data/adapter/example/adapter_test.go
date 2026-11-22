package example_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/wasm"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/example"
)

type testSink struct{}

func (testSink) Log(_ uint32, _ string) {}

func newTestRuntime(t *testing.T) *runtime.Runtime {
	t.Helper()
	ctx := context.Background()
	rt, err := runtime.NewRuntime(ctx, runtime.RuntimeOptions{
		LogSink: testSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(10 * time.Second)),
	})
	if err != nil {
		t.Fatalf("runtime.NewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	return rt
}

func newKeyRing(t *testing.T) (signature.KeyID, *signature.KeyRing, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	kr := signature.NewKeyRing()
	keyID := signature.KeyID("test-key")
	if err := kr.Add(keyID, pub); err != nil {
		t.Fatalf("kr.Add: %v", err)
	}
	return keyID, kr, priv
}

func TestReferenceAdapterPassesConformance(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	factory := func() core.Adapter {
		a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
		if err != nil {
			t.Fatalf("NewExampleAdapter: %v", err)
		}
		return a
	}

	adaptertest.Run(t, factory)
}

func TestReferenceAdapterID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	if got := string(a.ID()); got != "example" {
		t.Errorf("ID() = %q; want %q", got, "example")
	}
}

func TestReferenceAdapterVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	if got := a.Version(); got != "v1.0.0" {
		t.Errorf("Version() = %q; want %q", got, "v1.0.0")
	}
}

func TestReferenceAdapterSignatureLoadFailsOnTamper(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)

	signed := example.SignReference(keyID, priv)

	tampered := make([]byte, len(signed.Module))
	copy(tampered, signed.Module)
	tampered[len(tampered)/2] ^= 0xff

	tamperedSigned := example.SignedReference{
		Module:    tampered,
		Signature: signed.Signature,
	}

	_, err := example.NewExampleAdapter(ctx, rt, kr, tamperedSigned)
	if err == nil {
		t.Fatal("expected SIGNATURE_REJECTED error for tampered module, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.SIGNATURE_REJECTED {
		t.Errorf("expected SIGNATURE_REJECTED, got %s", ce.Code)
	}
}

func TestReferenceAdapterConnectQueryMutateRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "test-tenant",
		SourceID:  "test-source",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect returned nil connection")
	}
	if conn.ID() == "" {
		t.Error("connection ID is empty")
	}

	q := core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    "kv",
		Filter: core.FilterDoc{
			Root: core.FilterNode{
				Op:    core.FilterOpEq,
				Field: "key",
				Values: []core.FilterValue{
					core.NewStringFilterValue("foo"),
				},
			},
		},
		Limit:    10,
		Deadline: 5 * time.Second,
	}
	result, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if result.AdapterID == "" {
		t.Error("Query result.AdapterID is empty")
	}
	if result.RowCount < 0 {
		t.Errorf("Query result.RowCount is negative: %d", result.RowCount)
	}

	mut := core.Mutation{
		Source:   "test-source",
		Verb:     core.MutationVerbInsert,
		Target:   "kv",
		Deadline: 5 * time.Second,
	}
	mResult, err := a.Mutate(ctx, conn, mut)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if mResult.AdapterID == "" {
		t.Error("Mutate result.AdapterID is empty")
	}

	if err := a.Close(conn); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReferenceAdapterCapabilities(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	caps := a.Capabilities()
	if caps.SupportsStreaming {
		t.Error("expected SupportsStreaming=false")
	}
	if caps.SupportsTransactions {
		t.Error("expected SupportsTransactions=false")
	}
	if caps.SupportsSubscriptions {
		t.Error("expected SupportsSubscriptions=false")
	}
}

func TestSignReferenceDeterministic(t *testing.T) {
	t.Parallel()
	_, priv1, _ := ed25519.GenerateKey(rand.Reader)
	_, priv2, _ := ed25519.GenerateKey(rand.Reader)

	s1 := example.SignReference("k1", priv1)
	s2 := example.SignReference("k1", priv2)

	if len(s1.Module) != len(s2.Module) {
		t.Errorf("module length differs: %d vs %d", len(s1.Module), len(s2.Module))
	}
	for i := range s1.Module {
		if s1.Module[i] != s2.Module[i] {
			t.Errorf("module bytes differ at index %d", i)
			break
		}
	}
}

func TestReferenceAdapterUnknownKeyID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)

	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	signed := example.SignReference("signer-key", priv)

	emptyKR := signature.NewKeyRing()

	_, err := example.NewExampleAdapter(ctx, rt, emptyKR, signed)
	if err == nil {
		t.Fatal("expected error with empty key ring, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.SIGNATURE_REJECTED {
		t.Errorf("expected SIGNATURE_REJECTED, got %s", ce.Code)
	}
}

func TestReferenceAdapterShutdown(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	if err := a.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	_, err = a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "t",
		SourceID:  "s",
		AdapterID: a.ID(),
	})
	if err == nil {
		t.Fatal("expected error after Shutdown, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE after Shutdown, got %s", ce.Code)
	}
}

func TestReferenceAdapterPing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "t",
		SourceID:  "s",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	if err := a.Ping(ctx, conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestReferenceAdapterHealthCheck(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "t",
		SourceID:  "s",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	h, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if h.Status == core.HealthUnspecified {
		t.Error("HealthCheck returned HealthUnspecified; expected Degraded or Healthy")
	}
}

func TestReferenceAdapterStreamDisabled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}

	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "t",
		SourceID:  "s",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = a.Close(conn) }()

	_, err = a.Stream(ctx, conn, core.Query{})
	if err == nil {
		t.Fatal("expected FEATURE_DISABLED error from Stream, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("expected FEATURE_DISABLED, got %s", ce.Code)
	}
}

func TestNewExampleAdapterType(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	keyID, kr, priv := newKeyRing(t)
	signed := example.SignReference(keyID, priv)

	a, err := example.NewExampleAdapter(ctx, rt, kr, signed)
	if err != nil {
		t.Fatalf("NewExampleAdapter: %v", err)
	}
	var _ core.Adapter = a

	var _ *wasm.WasmAdapter = a
}
