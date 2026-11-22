package postgres

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type cancelTrackingDriver struct {
	*fakeDriver
	mu         sync.Mutex
	cancelPIDs []uint32
}

func (d *cancelTrackingDriver) Cancel(_ context.Context, pid uint32) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cancelPIDs = append(d.cancelPIDs, pid)
	return nil
}

func (d *cancelTrackingDriver) wasCancelledWith(pid uint32) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, p := range d.cancelPIDs {
		if p == pid {
			return true
		}
	}
	return false
}

func TestPostgres_Cancel_FiresPgCancelBackendOnCtxDone(t *testing.T) {
	t.Parallel()

	const connID = "test-conn-1"
	const pid = uint32(12345)

	drv := &cancelTrackingDriver{fakeDriver: &fakeDriver{}}

	lookup := func(id string) (uint32, bool) {
		if id == connID {
			return pid, true
		}
		return 0, false
	}

	killFn := NewKillFunc(drv, lookup)

	var _ base.KillFunc = killFn

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	killFn(ctx, connID)

	if !drv.wasCancelledWith(pid) {
		t.Errorf("expected Driver.Cancel to be called with pid=%d, got cancel PIDs: %v",
			pid, drv.cancelPIDs)
	}
}

func TestPostgres_Cancel_UnknownConnIDIsNoOp(t *testing.T) {
	t.Parallel()

	drv := &cancelTrackingDriver{fakeDriver: &fakeDriver{}}
	lookup := func(id string) (uint32, bool) { return 0, false }

	killFn := NewKillFunc(drv, lookup)
	killFn(context.Background(), "no-such-conn")

	drv.mu.Lock()
	defer drv.mu.Unlock()
	if len(drv.cancelPIDs) != 0 {
		t.Errorf("expected no Cancel calls for unknown connID, got: %v", drv.cancelPIDs)
	}
}

func TestPostgres_Cancel_ViaWatchdog(t *testing.T) {
	t.Parallel()

	const connID = "watcher-conn"
	const pid = uint32(99999)

	drv := &cancelTrackingDriver{fakeDriver: &fakeDriver{}}
	lookup := func(id string) (uint32, bool) {
		if id == connID {
			return pid, true
		}
		return 0, false
	}

	obs := &noopObserver{}
	killFn := NewKillFunc(drv, lookup)
	watcher := base.NewCancelWatcher(obs, killFn)

	ctx, cancel := context.WithCancel(context.Background())
	stop := watcher.Watch(ctx, connID)
	defer stop()

	cancel()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if drv.wasCancelledWith(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Errorf("watchdog did not fire Driver.Cancel with pid=%d within 500ms", pid)
}

type noopObserver struct{}

func (o *noopObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (o *noopObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}
func (o *noopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
