package s3

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type closeCounter struct {
	count atomic.Int32
}

func (c *closeCounter) Close() error {
	c.count.Add(1)
	return nil
}

func TestCancel_NoTimeout_ParentCancels(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := newCancelWatcher(parent, 0)
	defer w.Stop()

	if err := w.Ctx().Err(); err != nil {
		t.Errorf("Ctx err pre-cancel = %v, want nil", err)
	}
	cancel()
	select {
	case <-w.Ctx().Done():
	case <-time.After(100 * time.Millisecond):
		t.Error("parent cancel did not propagate")
	}
}

func TestCancel_Timeout_FiresAutomatically(t *testing.T) {
	w := newCancelWatcher(context.Background(), 20*time.Millisecond)
	defer w.Stop()

	select {
	case <-w.Ctx().Done():
	case <-time.After(200 * time.Millisecond):
		t.Error("timeout did not fire")
	}
}

func TestCancel_Stop_ClosesAttachedBody(t *testing.T) {
	w := newCancelWatcher(context.Background(), 0)
	cc := &closeCounter{}
	w.AttachBody(cc)
	w.Stop()
	if cc.count.Load() != 1 {
		t.Errorf("Close count = %d, want 1", cc.count.Load())
	}
}

func TestCancel_Stop_Idempotent(t *testing.T) {
	w := newCancelWatcher(context.Background(), 0)
	w.Stop()
	w.Stop()
}

func TestCancel_AttachBody_ReplaceClosesOnlyLatestOnStop(t *testing.T) {
	w := newCancelWatcher(context.Background(), 0)
	first := &closeCounter{}
	second := &closeCounter{}
	w.AttachBody(first)
	w.AttachBody(second)
	w.Stop()
	if first.count.Load() != 0 {
		t.Errorf("first body closed; want 0, got %d", first.count.Load())
	}
	if second.count.Load() != 1 {
		t.Errorf("second body close count = %d, want 1", second.count.Load())
	}
}
