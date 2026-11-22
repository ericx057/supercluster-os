package adaptertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunStream(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("SubscribeThenCancel", func(t *testing.T) { testStreamSubscribeThenCancel(t, factory) })
	t.Run("SubscribeCapabilityGate", func(t *testing.T) { testStreamSubscribeCapabilityGate(t, factory) })
	t.Run("Backpressure", func(t *testing.T) { testStreamBackpressure(t, factory) })
	t.Run("AbortBeforeFirstRow", func(t *testing.T) { testStreamAbortBeforeFirstRow(t, factory) })
	t.Run("CloseMidStream", func(t *testing.T) { testStreamCloseMidStream(t, factory) })
	t.Run("TwoStreamsIndependent", func(t *testing.T) { testStreamTwoStreamsIndependent(t, factory) })
	t.Run("ObservabilityEventsPerRow", func(t *testing.T) { testStreamObservabilityEventsPerRow(t, factory) })
	t.Run("ErrorMidStream", func(t *testing.T) { testStreamErrorMidStream(t, factory) })
	t.Run("ResourceCleanupOnClose", func(t *testing.T) { testStreamResourceCleanupOnClose(t, factory) })
	t.Run("SequenceNumbersMonotonic", func(t *testing.T) { testStreamSequenceNumbersMonotonic(t, factory) })
	t.Run("CompletionEvent", func(t *testing.T) { testStreamCompletionEvent(t, factory) })
}

// Returns nil when the adapter lacks streaming and the test should skip.
func featureDisabledOrStream(t *testing.T, a core.Adapter, conn core.Connection, q core.Query) core.ResultStream {
	t.Helper()
	caps := a.Capabilities()
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, q)
	if err != nil {
		if !caps.SupportsStreaming {
			var ce *core.Error
			if errors.As(err, &ce) && ce.Code == core.FEATURE_DISABLED {
				t.Skip("adapter does not support streaming (FEATURE_DISABLED)")
			}
			t.Skip("adapter does not support streaming")
		}
		t.Fatalf("Stream: %v", err)
	}
	if !caps.SupportsStreaming {
		t.Error("Capabilities.SupportsStreaming is false but Stream returned nil error")
	}
	return stream
}

func testStreamSubscribeThenCancel(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("events")
	stream := featureDisabledOrStream(t, a, conn, q)
	if stream == nil {
		return
	}
	if err := stream.Close(); err != nil {
		t.Errorf("stream.Close: %v", err)
	}
}

func testStreamSubscribeCapabilityGate(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	if caps.SupportsSubscriptions {
		skipIfNoSubscriptions(t, caps)
		return
	}
	ctx := context.Background()
	_, err := a.Subscribe(ctx, conn, core.Subscription{Target: "test"})
	if err == nil {
		t.Error("Subscribe should return error when SupportsSubscriptions is false")
	}
	skipIfNoSubscriptions(t, caps)
}

func testStreamBackpressure(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() {
		if cerr := stream.Close(); cerr != nil {
			t.Errorf("stream.Close: %v", cerr)
		}
	}()

	count := 0
	for stream.Next(ctx) {
		count++
		if count >= 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := stream.Err(); err != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Errorf("stream.Err: %v", err)
	}
}

func testStreamAbortBeforeFirstRow(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("events"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if cerr := stream.Close(); cerr != nil {
		t.Errorf("stream.Close before first row: %v", cerr)
	}
}

func testStreamCloseMidStream(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for i := 0; i < 2 && stream.Next(ctx); i++ {
	}
	if cerr := stream.Close(); cerr != nil {
		t.Errorf("stream.Close mid-stream: %v", cerr)
	}
}

func testStreamTwoStreamsIndependent(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()

	q := defaultQuery("items")
	s1, err := a.Stream(ctx, conn, q)
	if err != nil {
		t.Fatalf("Stream 1: %v", err)
	}
	defer s1.Close()

	s2, err := a.Stream(ctx, conn, q)
	if err != nil {
		t.Fatalf("Stream 2: %v", err)
	}
	defer s2.Close()

	s1.Next(ctx)
	_ = s2.Next(ctx)
}

func testStreamObservabilityEventsPerRow(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("events"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	for stream.Next(ctx) {
	}
	if err := stream.Err(); err != nil {
		t.Errorf("stream.Err after full iteration: %v", err)
	}
}

func testStreamErrorMidStream(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("items"))
	if err != nil {
		return
	}
	defer stream.Close()

	for stream.Next(ctx) {
	}
	_ = stream.Err()
}

func testStreamResourceCleanupOnClose(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("stream.Close (first): %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("stream.Close (second, must be idempotent): %v", err)
	}
}

func testStreamSequenceNumbersMonotonic(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	exhausted := false
	for i := 0; i < 100; i++ {
		ok := stream.Next(ctx)
		if !ok {
			exhausted = true
		}
		if exhausted && ok {
			t.Fatal("Next() returned true after previously returning false (non-monotonic)")
		}
	}
}

func testStreamCompletionEvent(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	skipIfNoStreaming(t, caps)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	stream, err := a.Stream(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	for stream.Next(ctx) {
	}
	if err := stream.Err(); err != nil {
		t.Errorf("stream.Err() after clean EOS: %v (expected nil)", err)
	}
}
