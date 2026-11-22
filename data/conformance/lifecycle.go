package conformance

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func runLifecycle(t *testing.T, s Suite) {
	t.Helper()

	t.Run("Connect_Succeeds_WithValidConfig", func(t *testing.T) {
		a := s.Factory(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		conn, err := a.Connect(ctx, s.Config)
		if err != nil {
			t.Fatalf("Connect failed with valid config: %v", err)
		}
		if conn == nil {
			t.Fatal("Connect returned nil Connection on success")
		}
		if conn.ID() == "" {
			t.Error("Connection.ID() is empty; must be non-empty per core.Connection contract")
		}
		_ = a.Close(conn)
	})

	t.Run("Connect_RejectsInvalidConfig", func(t *testing.T) {
		a := s.Factory(t)
		bad := s.Config
		bad.Tenant = ""
		_, err := a.Connect(context.Background(), bad)
		if err == nil {
			t.Fatal("Connect with empty Tenant returned nil error")
		}
		assertCoreError(t, err,
			core.INVALID_QUERY,
			core.PERMISSION_DENIED,
			core.SOURCE_UNAVAILABLE,
		)
	})

	t.Run("Ping_AfterConnect_Succeeds", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		if err := a.Ping(context.Background(), conn); err != nil {
			t.Fatalf("Ping after Connect failed: %v", err)
		}
	})

	t.Run("HealthCheck_AfterConnect_ReturnsNonNil", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		h, err := a.HealthCheck(context.Background(), conn)
		if err != nil {
			t.Fatalf("HealthCheck after Connect failed: %v", err)
		}
		if h.Status == core.HealthUnspecified {
			t.Error("HealthCheck returned HealthUnspecified on a freshly-connected adapter")
		}
		if h.ConnPoolMax < 0 {
			t.Errorf("HealthCheck returned negative ConnPoolMax=%d", h.ConnPoolMax)
		}
	})

	t.Run("Close_IsIdempotent", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		if err := a.Close(conn); err != nil {
			t.Fatalf("first Close failed: %v", err)
		}
		err := a.Close(conn)
		if err == nil {
			return
		}
		if _, ok := err.(*core.Error); !ok {
			t.Fatalf("second Close returned non-typed error: %T %v", err, err)
		}
	})

	t.Run("OperationsAfterClose_ReturnsTypedError", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		if err := a.Close(conn); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		_, err := a.Query(context.Background(), conn, s.ValidQuery)
		// SOURCE_UNAVAILABLE is canonical; INTERNAL_ERROR is accepted from adapters
		// that detect closure lazily.
		assertCoreError(t, err,
			core.SOURCE_UNAVAILABLE,
			core.INVALID_QUERY,
			core.INTERNAL_ERROR,
		)
	})
}
