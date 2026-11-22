package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func runSandboxCompliance(t *testing.T, s Suite) {
	t.Helper()

	t.Run("Query_HonorsContextDeadline", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		done := make(chan struct{})
		var err error
		go func() {
			_, err = a.Query(ctx, conn, s.ValidQuery)
			close(done)
		}()
		select {
		case <-done:
			_ = err
		case <-time.After(200 * time.Millisecond):
			t.Fatal("Query did not return within 200ms of a 50ms deadline; adapter is bypassing ctx")
		}
	})

	t.Run("Mutate_HonorsContextDeadline", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		done := make(chan struct{})
		var err error
		go func() {
			_, err = a.Mutate(ctx, conn, s.ValidMutation)
			close(done)
		}()
		select {
		case <-done:
			_ = err
		case <-time.After(200 * time.Millisecond):
			t.Fatal("Mutate did not return within 200ms of a 50ms deadline; adapter is bypassing ctx")
		}
	})

	t.Run("Adapter_DoesNotReturnAfterCancelWithoutError", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := a.Query(ctx, conn, s.ValidQuery)
		if err == nil {
			t.Fatal("Query returned nil after pre-cancelled ctx; adapter is silently swallowing cancellation")
		}
	})

	t.Run("Adapter_DoesNotPanic_OnEmptyFilter", func(t *testing.T) {
		// An empty filter AST is legal: translating or rejecting it is fine, panicking
		// is not.
		a, conn := connectFresh(t, s)
		q := s.ValidQuery
		q.Filter = core.FilterDoc{}
		done := make(chan any, 1)
		go func() {
			defer func() {
				if r := recover(); r != nil {
					done <- r
					return
				}
				done <- nil
			}()
			_, _ = a.Query(context.Background(), conn, q)
		}()
		select {
		case r := <-done:
			if r != nil {
				t.Fatalf("Query panicked on empty Filter: %v", r)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("Query with empty Filter did not return within 1s")
		}
	})
}
