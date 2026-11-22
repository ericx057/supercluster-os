package base

import (
	"context"
	"sync"
)

// KillFunc gets a context independent of the cancelled ctx and must not block for more than
// a few seconds, or the poison detector starts flagging the connection.
type KillFunc func(ctx context.Context, connID string)

type CancelWatcher struct {
	observer Observer
	killFn   KillFunc
}

// NewCancelWatcher returns nil if either argument is nil.
func NewCancelWatcher(observer Observer, killFn KillFunc) *CancelWatcher {
	if observer == nil || killFn == nil {
		return nil
	}
	return &CancelWatcher{observer: observer, killFn: killFn}
}

// Watch: stop must be called on natural completion or the goroutine lives until ctx ends.
// Only one of ctx cancellation and stop wins, so the kill runs at most once.
func (w *CancelWatcher) Watch(ctx context.Context, connID string) func() {
	if w == nil {
		// A nil watcher gives a no-op stop: the caller still gets QUERY_TIMEOUT, but the source query is not killed.
		return func() {}
	}
	var once sync.Once
	done := make(chan struct{})
	stop := func() {
		once.Do(func() { close(done) })
	}
	go func() {
		select {
		case <-ctx.Done():
			once.Do(func() {
				close(done)
				w.fireWithRecover(ctx, connID)
			})
		case <-done:
		}
	}()
	return stop
}

// fireWithRecover logs a panicking kill function at WARN instead of re-panicking.
func (w *CancelWatcher) fireWithRecover(ctx context.Context, connID string) {
	defer func() {
		if r := recover(); r != nil {
			w.observer.Log(ctx, LogLevelWarn, "cancel_hook_panic", map[string]string{
				"connection_id": connID,
			})
		}
	}()
	// The caller's ctx is already cancelled and would short-circuit the kill.
	w.killFn(context.Background(), connID)
}
