package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func happyMutation() core.Mutation {
	return core.Mutation{
		Source:         "src-x",
		Target:         "Apply",
		Verb:           core.MutationVerbUpsert,
		IdempotencyKey: "idem-1",
		Record: map[string]core.FilterValue{
			"message": core.NewStringFilterValue("payload"),
		},
	}
}

func mutateAdapter(t *testing.T, unary func(ctx context.Context, method string, req, resp proto.Message, md metadata.MD) error) (*GrpcAdapter, core.Connection) {
	t.Helper()
	drv := fakeDriver{unaryFn: unary}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cfg := connectionConfigFromOpts(t)
	cfg.Options["operations"] = `[
		{"name":"Apply","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest","idempotency_metadata_key":"x-idem-key"},
		{"name":"Ping","kind":"query","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}
	]`
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = a.Close(conn) })
	return a, conn
}

func TestMutate_HappyPath(t *testing.T) {
	t.Parallel()
	var gotMD metadata.MD
	a, conn := mutateAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, md metadata.MD) error {
		gotMD = md
		return nil
	})
	res, err := a.Mutate(context.Background(), conn, happyMutation())
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if vals := gotMD.Get("x-idem-key"); len(vals) != 1 || vals[0] != "idem-1" {
		t.Errorf("idempotency-key metadata missing or wrong: %v", vals)
	}
	if res.AdapterID != "grpc" {
		t.Errorf("Result.AdapterID: got %q", res.AdapterID)
	}
}

func TestMutate_UnknownOperation(t *testing.T) {
	t.Parallel()
	a, conn := mutateAdapter(t, nil)
	m := happyMutation()
	m.Target = "ghost"
	_, err := a.Mutate(context.Background(), conn, m)
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_operation_unknown")
}

func TestMutate_WrongKind(t *testing.T) {
	t.Parallel()
	a, conn := mutateAdapter(t, nil)
	m := happyMutation()
	m.Target = "Ping"
	_, err := a.Mutate(context.Background(), conn, m)
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_mutate_wrong_kind")
}

func TestMutate_BadRecord(t *testing.T) {
	t.Parallel()
	a, conn := mutateAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error { return nil })
	m := happyMutation()
	m.Record["message"] = core.NewInt64FilterValue(42)
	_, err := a.Mutate(context.Background(), conn, m)
	assertGrpcError(t, err, core.INVALID_QUERY, "rpc_message_type_mismatch")
}

func TestMutate_IdempotencyKeyAbsentWhenNotConfigured(t *testing.T) {
	t.Parallel()
	drv := fakeDriver{}
	var gotMD metadata.MD
	drv.unaryFn = func(_ context.Context, _ string, _, _ proto.Message, md metadata.MD) error {
		gotMD = md
		return nil
	}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cfg := connectionConfigFromOpts(t)
	cfg.Options["operations"] = `[{"name":"Apply","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}]`
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	if _, err := a.Mutate(context.Background(), conn, happyMutation()); err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if vals := gotMD.Get("x-idem-key"); len(vals) != 0 {
		t.Errorf("idem key emitted when not configured: %v", vals)
	}
}

func TestMutate_ForeignConnectionRejected(t *testing.T) {
	t.Parallel()
	a, _ := mutateAdapter(t, nil)
	_, err := a.Mutate(context.Background(), &fakeConnection{}, happyMutation())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_connection_foreign")
}

func TestMutate_ClosedConnectionRejected(t *testing.T) {
	t.Parallel()
	a, conn := mutateAdapter(t, nil)
	_ = a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, happyMutation())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_mutate_connection_closed")
}
