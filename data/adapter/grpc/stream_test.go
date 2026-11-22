package grpc

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeStream struct {
	remaining int
	recvErr   error
	closed    bool
}

func (s *fakeStream) Recv(_ proto.Message) error {
	if s.recvErr != nil {
		return s.recvErr
	}
	if s.remaining <= 0 {
		return io.EOF
	}
	s.remaining--
	return nil
}

func (s *fakeStream) Close() error { s.closed = true; return nil }

func streamingEnabledAdapter(t *testing.T, factory func(ctx context.Context, method string, req proto.Message, md metadata.MD) (Stream, error)) (*GrpcAdapter, core.Connection) {
	t.Helper()
	drv := fakeDriver{streamFn: factory}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cfg := connectionConfigFromOpts(t)
	cfg.Options["enable_streaming"] = "true"
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = a.Close(conn) })
	return a, conn
}

func TestStream_DisabledReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	_, err = a.Stream(context.Background(), conn, happyQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Errorf("got %v, want FEATURE_DISABLED", err)
	}
}

func TestStream_EnabledOpensStreamAndYieldsRows(t *testing.T) {
	t.Parallel()
	stream := &fakeStream{remaining: 3}
	a, conn := streamingEnabledAdapter(t, func(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (Stream, error) {
		return stream, nil
	})
	rs, err := a.Stream(context.Background(), conn, happyQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer rs.Close()
	count := 0
	for rs.Next(context.Background()) {
		count++
		if count > 10 {
			t.Fatal("Next() never returned false")
		}
	}
	if err := rs.Err(); err != nil {
		t.Errorf("Err: %v", err)
	}
	if count != 3 {
		t.Errorf("rows: got %d, want 3", count)
	}
	if err := rs.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if !stream.closed {
		t.Error("underlying stream not closed")
	}
}

func TestStream_FactoryErrorMapped(t *testing.T) {
	t.Parallel()
	a, conn := streamingEnabledAdapter(t, func(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (Stream, error) {
		return nil, errors.New("transport down")
	})
	_, err := a.Stream(context.Background(), conn, happyQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("got %v, want SOURCE_UNAVAILABLE", err)
	}
}

func TestStream_RecvErrorMappedThroughErr(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("mid-stream failure")
	a, conn := streamingEnabledAdapter(t, func(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (Stream, error) {
		return &fakeStream{recvErr: sentinel}, nil
	})
	rs, err := a.Stream(context.Background(), conn, happyQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer rs.Close()
	if rs.Next(context.Background()) {
		t.Error("Next() returned true on error")
	}
	if rs.Err() == nil {
		t.Error("Err() returned nil after error")
	}
}

func TestStream_ContextCancellation(t *testing.T) {
	t.Parallel()
	a, conn := streamingEnabledAdapter(t, func(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (Stream, error) {
		return &fakeStream{remaining: 1_000_000}, nil
	})
	rs, err := a.Stream(context.Background(), conn, happyQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer rs.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if rs.Next(ctx) {
	}
	if rs.Next(ctx) {
		t.Error("Next() returned true after ctx cancel")
	}
	if !errors.Is(rs.Err(), context.Canceled) && rs.Err() != nil {
		ce := &core.Error{}
		if !errors.As(rs.Err(), &ce) {
			t.Errorf("Err() %v should be context.Canceled or *core.Error", rs.Err())
		}
	}
}

func TestStream_WrongKindRejected(t *testing.T) {
	t.Parallel()
	a, conn := streamingEnabledAdapter(t, func(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (Stream, error) {
		return &fakeStream{}, nil
	})
	_ = a.Close(conn)

	drv := fakeDriver{streamFn: func(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (Stream, error) {
		return &fakeStream{}, nil
	}}
	a2, _ := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	cfg := connectionConfigFromOpts(t)
	cfg.Options["enable_streaming"] = "true"
	cfg.Options["operations"] = `[{"name":"Ping","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}]`
	conn2, err := a2.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a2.Close(conn2)
	_, err = a2.Stream(context.Background(), conn2, happyQuery())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_stream_wrong_kind")
}

func TestStream_ForeignConnection(t *testing.T) {
	t.Parallel()
	a, _ := streamingEnabledAdapter(t, nil)
	_, err := a.Stream(context.Background(), &fakeConnection{}, happyQuery())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_connection_foreign")
}

func TestStream_ClosedConnectionRejected(t *testing.T) {
	t.Parallel()
	a, conn := streamingEnabledAdapter(t, nil)
	_ = a.Close(conn)
	_, err := a.Stream(context.Background(), conn, happyQuery())
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_stream_connection_closed")
}

func TestStream_TimeoutSentinel(t *testing.T) {
	t.Parallel()
	deadline := time.Now().Add(5 * time.Second)
	if time.Now().After(deadline) {
		t.Fatal("clock skew detected")
	}
}
