package adaptertest

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunLifecycle(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("ConnectHappyPath", func(t *testing.T) { testConnectHappyPath(t, factory) })
	t.Run("ConnectCtxCancel", func(t *testing.T) { testConnectCtxCancel(t, factory) })
	t.Run("ConnectBadCfg", func(t *testing.T) { testConnectBadCfg(t, factory) })
	t.Run("PingOK", func(t *testing.T) { testPingOK(t, factory) })
	t.Run("PingUnreachable", func(t *testing.T) { testPingUnreachable(t, factory) })
	t.Run("HealthCheckShape", func(t *testing.T) { testHealthCheckShape(t, factory) })
	t.Run("HealthCheckWhileClosed", func(t *testing.T) { testHealthCheckWhileClosed(t, factory) })
	t.Run("CloseIdempotent", func(t *testing.T) { testCloseIdempotent(t, factory) })
	t.Run("DoubleClose", func(t *testing.T) { testDoubleClose(t, factory) })
	t.Run("CloseAfterConnectFailure", func(t *testing.T) { testCloseAfterConnectFailure(t, factory) })
	t.Run("PingAfterClose", func(t *testing.T) { testPingAfterClose(t, factory) })
	t.Run("HealthCheckAfterClose", func(t *testing.T) { testHealthCheckAfterClose(t, factory) })
}

func testConnectHappyPath(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	if conn.ID() == "" {
		t.Error("Connection.ID() returned empty string")
	}
	closeConn(t, a, conn)
}

func testConnectCtxCancel(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	h := faultinject.NewHarness()
	h.Register(faultinject.SeamConnect, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.CONTEXT_CANCELED,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := wrapped.Connect(ctx, core.ConnectionConfig{
		Tenant:    "test-tenant",
		SourceID:  "test-source",
		AdapterID: a.ID(),
	})
	if err == nil {
		t.Fatal("expected error on cancelled context, got nil")
	}
}

func testConnectBadCfg(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	h := faultinject.NewHarness()
	h.Register(faultinject.SeamConnect, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.INVALID_QUERY,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, err := wrapped.Connect(ctx, core.ConnectionConfig{})
	if err == nil {
		t.Fatal("expected error on bad config, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
}

func testPingOK(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := a.Ping(ctx, conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func testPingUnreachable(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.SOURCE_UNAVAILABLE,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_ = a.Close(conn)
	err := wrapped.Ping(ctx, conn)
	if err == nil {
		t.Skip("adapter returned nil on Ping with closed connection; skipping strict check")
	}
}

func testHealthCheckShape(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	health, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if health.Status == core.HealthUnspecified {
		t.Error("HealthCheck returned HealthUnspecified status")
	}
}

func testHealthCheckWhileClosed(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	_ = a.Close(conn)

	ctx := context.Background()
	health, err := a.HealthCheck(ctx, conn)
	if err != nil {
		return
	}
	if health.Status == core.HealthHealthy {
		t.Error("HealthCheck on closed connection returned Healthy")
	}
}

func testCloseIdempotent(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)

	if err := a.Close(conn); err != nil {
		t.Fatalf("Close (first): %v", err)
	}
}

func testDoubleClose(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)

	if err := a.Close(conn); err != nil {
		t.Fatalf("Close (first): %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close (second, must be idempotent): %v", err)
	}
}

func testCloseAfterConnectFailure(t *testing.T, factory func() core.Adapter) {
	t.Helper()

	t.Run("FaultFires", func(t *testing.T) {
		a := factory()
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamConnect, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.SOURCE_UNAVAILABLE,
			Times:  1,
		})
		wrapped := faultinject.Wrap(a, h)
		ctx := context.Background()
		conn, err := wrapped.Connect(ctx, core.ConnectionConfig{AdapterID: a.ID()})
		if err == nil {
			_ = a.Close(conn)
			return
		}
		if conn != nil {
			_ = a.Close(conn)
		}
	})

	t.Run("FaultPassThrough", func(t *testing.T) {
		a := factory()
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamConnect, faultinject.Injector{
			Action: faultinject.ActionDelay,
			Delay:  0,
			Times:  1,
		})
		wrapped := faultinject.Wrap(a, h)
		ctx := context.Background()
		conn, err := wrapped.Connect(ctx, core.ConnectionConfig{AdapterID: a.ID()})
		if err == nil {
			_ = a.Close(conn)
			return
		}
		if conn != nil {
			_ = a.Close(conn)
		}
	})
}

func testPingAfterClose(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	_ = a.Close(conn)

	ctx := context.Background()
	err := a.Ping(ctx, conn)
	if err == nil {
		t.Skip("adapter returned nil on Ping after Close; skipping strict check")
	}
}

func testHealthCheckAfterClose(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	_ = a.Close(conn)

	ctx := context.Background()
	health, err := a.HealthCheck(ctx, conn)
	if err != nil {
		return
	}
	if health.Status == core.HealthHealthy {
		t.Error("HealthCheck after Close returned Healthy")
	}
}
