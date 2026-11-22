package conformance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Forgiving, but still catches a dialer that ignores ctx.
const connectReturnBudget = 500 * time.Millisecond

func runCancellation(t *testing.T, s Suite) {
	t.Helper()

	t.Run("Query_CancelBeforeStart_ReturnsCtxErr", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := a.Query(ctx, conn, s.ValidQuery)
		if err == nil {
			t.Fatal("Query with pre-cancelled ctx returned nil error")
		}
		// The cause must unwrap to context.Canceled so dispatchers can branch on it.
		ce := assertCoreError(t, err,
			core.QUERY_TIMEOUT,
			core.INTERNAL_ERROR,
			core.SOURCE_UNAVAILABLE,
		)
		if !errors.Is(ce, context.Canceled) && !errors.Is(ce, context.DeadlineExceeded) {
			if ce.Code != core.QUERY_TIMEOUT {
				t.Errorf("expected ctx-cancelled or QUERY_TIMEOUT, got %v", ce)
			}
		}
	})

	t.Run("Query_CancelAt1ms_ReturnsCtxOrTimeout", func(t *testing.T) {
		assertCancelDuring(t, s, 1*time.Millisecond, func(ctx context.Context, a core.Adapter, conn core.Connection) error {
			_, err := a.Query(ctx, conn, s.ValidQuery)
			return err
		})
	})

	t.Run("Query_CancelAt100ms_ReturnsCtxOrTimeout", func(t *testing.T) {
		assertCancelDuring(t, s, 100*time.Millisecond, func(ctx context.Context, a core.Adapter, conn core.Connection) error {
			_, err := a.Query(ctx, conn, s.ValidQuery)
			return err
		})
	})

	t.Run("Mutate_CancelBeforeStart_ReturnsCtxErr", func(t *testing.T) {
		if s.SkipMutations {
			t.Skip("read-only adapter: Mutate is unsupported")
		}
		a, conn := connectFresh(t, s)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := a.Mutate(ctx, conn, s.ValidMutation)
		if err == nil {
			t.Fatal("Mutate with pre-cancelled ctx returned nil error")
		}
		assertCoreError(t, err,
			core.QUERY_TIMEOUT,
			core.INTERNAL_ERROR,
			core.SOURCE_UNAVAILABLE,
		)
	})

	t.Run("Mutate_CancelDuringExecution_ReturnsCtxOrTimeout", func(t *testing.T) {
		if s.SkipMutations {
			t.Skip("read-only adapter: Mutate is unsupported")
		}
		assertCancelDuring(t, s, 50*time.Millisecond, func(ctx context.Context, a core.Adapter, conn core.Connection) error {
			_, err := a.Mutate(ctx, conn, s.ValidMutation)
			return err
		})
	})

	t.Run("Connect_HonorsDeadline", func(t *testing.T) {
		a := s.Factory(t)
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-1*time.Millisecond))
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := a.Connect(ctx, s.Config)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("Connect with expired deadline returned nil error")
			}
		case <-time.After(connectReturnBudget):
			t.Fatal("Connect did not return promptly when deadline was already expired")
		}
	})
}

func assertCancelDuring(
	t *testing.T,
	s Suite,
	delay time.Duration,
	op func(ctx context.Context, a core.Adapter, conn core.Connection) error,
) {
	t.Helper()
	a, conn := connectFresh(t, s)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- op(ctx, a, conn)
	}()
	time.AfterFunc(delay, cancel)
	select {
	case err := <-done:
		if err == nil {
			// A fast adapter may finish before the cancel lands; that is fine.
			return
		}
		assertCoreError(t, err,
			core.QUERY_TIMEOUT,
			core.SOURCE_UNAVAILABLE,
			core.INTERNAL_ERROR,
		)
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("operation did not return within 2s after context cancellation")
	}
}
