package s3

import (
	"context"
	"io"
	"sync"
	"time"
)

// The SDK aborts in-flight HTTP requests on ctx cancel; an attached Body is also
// closed so a slow stream chunk cannot block Next.
type cancelWatcher struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu   sync.Mutex
	body io.Closer
}

// timeout <= 0 adds no deadline; the parent's cancellation still governs.
func newCancelWatcher(parent context.Context, timeout time.Duration) *cancelWatcher {
	if timeout <= 0 {
		ctx, cancel := context.WithCancel(parent)
		return &cancelWatcher{ctx: ctx, cancel: cancel}
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	return &cancelWatcher{ctx: ctx, cancel: cancel}
}

func (w *cancelWatcher) Ctx() context.Context { return w.ctx }

func (w *cancelWatcher) AttachBody(rc io.Closer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.body = rc
}

// Idempotent.
func (w *cancelWatcher) Stop() {
	w.mu.Lock()
	body := w.body
	w.body = nil
	w.mu.Unlock()
	if body != nil {
		_ = body.Close()
	}
	w.cancel()
}
