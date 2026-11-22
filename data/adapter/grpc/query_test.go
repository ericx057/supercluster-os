package grpc

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func happyQuery() core.Query {
	return core.Query{
		Source:    "src-x",
		Target:    "Ping",
		Operation: core.OperationSelect,
		Parameters: map[string]core.FilterValue{
			"message": core.NewStringFilterValue("hello"),
		},
	}
}

func queryAdapter(t *testing.T, unary func(ctx context.Context, method string, req, resp proto.Message, md metadata.MD) error) (*GrpcAdapter, core.Connection) {
	t.Helper()
	drv := fakeDriver{unaryFn: unary}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = a.Close(conn) })
	return a, conn
}

func TestQuery_HappyPath(t *testing.T) {
	t.Parallel()
	var gotMethod string
	var gotMD metadata.MD
	drv := func(_ context.Context, method string, _, _ proto.Message, md metadata.MD) error {
		gotMethod = method
		gotMD = md
		return nil
	}
	a, conn := queryAdapter(t, drv)
	res, err := a.Query(context.Background(), conn, happyQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if gotMethod != "/test.v1.Echo/Ping" {
		t.Errorf("method: got %q", gotMethod)
	}
	if vals := gotMD.Get("authorization"); len(vals) != 1 || !strings.HasPrefix(vals[0], "Bearer ") {
		t.Errorf("authorization header missing or malformed: %v", vals)
	}
	if res.AdapterID != "grpc" {
		t.Errorf("Result.AdapterID: got %q", res.AdapterID)
	}
	if res.AdapterVersion == "" {
		t.Error("Result.AdapterVersion empty")
	}
}

func TestQuery_UnknownOperation(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, nil)
	q := happyQuery()
	q.Target = "ghost"
	_, err := a.Query(context.Background(), conn, q)
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_operation_unknown")
}

func TestQuery_WrongKind(t *testing.T) {
	t.Parallel()
	drv := fakeDriver{}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cfg := connectionConfigFromOpts(t)
	cfg.Options["operations"] = `[{"name":"Ping","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}]`
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	_, err = a.Query(context.Background(), conn, happyQuery())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_query_wrong_kind")
}

func TestQuery_BadParameter(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error { return nil })
	q := happyQuery()
	q.Parameters["message"] = core.NewInt64FilterValue(42)
	_, err := a.Query(context.Background(), conn, q)
	assertGrpcError(t, err, core.INVALID_QUERY, "rpc_message_type_mismatch")
}

func TestQuery_TransportUnavailableMappedToSourceUnavailable(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error {
		return status.Error(codes.Unavailable, "backend down")
	})
	_, err := a.Query(context.Background(), conn, happyQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("got %v, want SOURCE_UNAVAILABLE", err)
	}
}

func TestQuery_DeadlinePropagatedViaMetadata(t *testing.T) {
	t.Parallel()
	var gotMD metadata.MD
	a, conn := queryAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, md metadata.MD) error {
		gotMD = md
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_, err := a.Query(ctx, conn, happyQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(gotMD.Get("grpc-timeout")) == 0 {
		t.Error("grpc-timeout metadata absent")
	}
}

func TestQuery_ForeignConnection(t *testing.T) {
	t.Parallel()
	a, _ := queryAdapter(t, nil)
	_, err := a.Query(context.Background(), &fakeConnection{}, happyQuery())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_connection_foreign")
}

func TestQuery_StatementTimeoutApplied(t *testing.T) {
	t.Parallel()
	var observedDeadline time.Time
	a, conn := queryAdapter(t, func(ctx context.Context, _ string, _, _ proto.Message, _ metadata.MD) error {
		d, ok := ctx.Deadline()
		if !ok {
			t.Error("driver ctx must carry a deadline")
		}
		observedDeadline = d
		return nil
	})
	if _, err := a.Query(context.Background(), conn, happyQuery()); err != nil {
		t.Fatalf("Query: %v", err)
	}
	if observedDeadline.IsZero() {
		t.Error("ctx deadline missing")
	}
	if time.Until(observedDeadline) > 31*time.Second {
		t.Errorf("deadline too far in future: %v", time.Until(observedDeadline))
	}
}

func TestQuery_NilParametersAccepted(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error { return nil })
	q := happyQuery()
	q.Parameters = nil
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Errorf("Query: %v", err)
	}
}

func TestQuery_NullFilterValueDropped(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error { return nil })
	q := happyQuery()
	q.Parameters["message"] = core.NewNullFilterValue()
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Errorf("Query: %v", err)
	}
}

func TestQuery_ClosedConnectionRejected(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, nil)
	_ = a.Close(conn)
	_, err := a.Query(context.Background(), conn, happyQuery())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_query_connection_closed")
}

func TestQuery_PreCancelledCtxRejected(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error {
		t.Error("driver invoked despite cancelled ctx")
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := a.Query(ctx, conn, happyQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("got %v, want QUERY_TIMEOUT", err)
	}
}

func assertGrpcError(t *testing.T, err error, code core.ErrorCode, token string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with token %s, got nil", token)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != code {
		t.Errorf("code: got %v, want %v", ce.Code, code)
	}
	if !strings.Contains(ce.Message, token) {
		t.Errorf("token %s not in %q", token, ce.Message)
	}
}
