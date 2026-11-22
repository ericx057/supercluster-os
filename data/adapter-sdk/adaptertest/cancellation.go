package adaptertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunCancellation(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("CancelAtConnect", func(t *testing.T) { testCancelAtConnect(t, factory) })
	t.Run("CancelAtQueryStart", func(t *testing.T) { testCancelAtQueryStart(t, factory) })
	t.Run("CancelAtQueryMid", func(t *testing.T) { testCancelAtQueryMid(t, factory) })
	t.Run("CancelAtQueryEnd", func(t *testing.T) { testCancelAtQueryEnd(t, factory) })
	t.Run("CancelSeam", func(t *testing.T) { testCancelSeam(t, factory) })
	t.Run("CloseSeam", func(t *testing.T) { testCloseSeam(t, factory) })
	t.Run("CancelPropagationDeadline", func(t *testing.T) { testCancelPropagationDeadline(t, factory) })
	t.Run("CancelCleansBudget", func(t *testing.T) { testCancelCleansBudget(t, factory) })
	t.Run("NestedCtxCancel", func(t *testing.T) { testNestedCtxCancel(t, factory) })
	t.Run("CancelDuringPanicSafe", func(t *testing.T) { testCancelDuringPanicSafe(t, factory) })
}

func testCancelAtConnect(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	h := faultinject.NewHarness()
	h.Register(faultinject.SeamConnect, faultinject.Injector{
		Action: faultinject.ActionCancel,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	conn, err := wrapped.Connect(ctx, core.ConnectionConfig{AdapterID: a.ID()})
	if conn != nil {
		_ = a.Close(conn)
	}
	_ = err
}

func testCancelAtQueryStart(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionCancel,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, err := wrapped.Query(ctx, conn, defaultQuery("users"))
	if err == nil {
		t.Error("expected error from ActionCancel at QueryStart, got nil")
	}
}

func testCancelAtQueryMid(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryEnd, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.QUERY_TIMEOUT,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, err := wrapped.Query(ctx, conn, defaultQuery("users"))
	if err == nil {
		t.Error("expected error from fault at QueryEnd, got nil")
	}
	assertCoreError(t, err, core.QUERY_TIMEOUT)
}

func testCancelAtQueryEnd(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryEnd, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.CONTEXT_CANCELED,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, err := wrapped.Query(ctx, conn, defaultQuery("orders"))
	if err == nil {
		t.Error("expected CONTEXT_CANCELED from QueryEnd injection, got nil")
	}
	assertCoreError(t, err, core.CONTEXT_CANCELED)
}

func testCancelSeam(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamCancellation, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.CONTEXT_CANCELED,
		Times:  1,
	})
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionCancel,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, err := wrapped.Query(ctx, conn, defaultQuery("events"))
	if err == nil {
		t.Error("expected error from cancellation seam, got nil")
	}
}

func testCloseSeam(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamClose, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.INTERNAL_ERROR,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	err := wrapped.Close(conn)
	if err == nil {
		t.Error("expected error from SeamClose injection, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
}

func testCancelPropagationDeadline(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := a.Query(ctx, conn, defaultQuery("items"))
	elapsed := time.Since(start)
	if err == nil {
		if elapsed > 200*time.Millisecond {
			t.Errorf("query did not respect 100ms deadline: took %v", elapsed)
		}
		return
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("cancel propagation took %v; expected <=500ms", elapsed)
	}
}

func testCancelCleansBudget(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionCancel,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, _ = wrapped.Query(ctx, conn, defaultQuery("items"))

	_, err := a.Query(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Errorf("query after cancel left adapter in bad state: %v", err)
	}
}

func testNestedCtxCancel(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	parent, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()

	child, childCancel := context.WithCancel(parent)
	childCancel()

	done := make(chan error, 1)
	go func() {
		_, err := a.Query(child, conn, defaultQuery("items"))
		done <- err
	}()

	select {
	case err := <-done:
		_ = err
	case <-time.After(500 * time.Millisecond):
		t.Error("query with cancelled child ctx did not return within 500ms")
	}

	select {
	case <-parent.Done():
		t.Error("parent context was cancelled by child cancellation")
	default:
	}
}

func testCancelDuringPanicSafe(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionPanic,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	panicked := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
			}
		}()
		ctx := context.Background()
		_, _ = wrapped.Query(ctx, conn, defaultQuery("items"))
	}()

	if !panicked {
		t.Error("expected panic from ActionPanic injection, but none occurred")
	}
}
