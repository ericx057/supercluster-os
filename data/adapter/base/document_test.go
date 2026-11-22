package base_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeDocDriver struct {
	dials atomic.Int32
}

func (d *fakeDocDriver) Dial(_ context.Context, _ core.ConnectionConfig) (core.Connection, error) {
	d.dials.Add(1)
	return nil, nil
}

type recordingKill struct {
	calls atomic.Int32
	last  atomic.Value
}

func (r *recordingKill) fn() base.KillFunc {
	return func(_ context.Context, connID string) {
		r.calls.Add(1)
		r.last.Store(connID)
	}
}

func newDocForTest(t *testing.T, drv base.DocumentDriver, opts ...base.DocumentOption) *base.DocumentAdapter {
	t.Helper()
	box, err := base.NewBaseAdapter("document-test",
		base.WithObserver(&stubObserver{}),
		base.WithSandbox(&stubSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	da := base.NewDocumentAdapter(box, drv, opts...)
	if da == nil {
		t.Fatal("NewDocumentAdapter returned nil")
	}
	return da
}

func TestNewDocumentAdapter_RequiresBase(t *testing.T) {
	t.Parallel()
	if got := base.NewDocumentAdapter(nil, &fakeDocDriver{}); got != nil {
		t.Fatal("NewDocumentAdapter(nil, drv) returned non-nil")
	}
}

func TestNewDocumentAdapter_RequiresDriver(t *testing.T) {
	t.Parallel()
	box, err := base.NewBaseAdapter("document-test",
		base.WithObserver(&stubObserver{}),
		base.WithSandbox(&stubSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	if got := base.NewDocumentAdapter(box, nil); got != nil {
		t.Fatal("NewDocumentAdapter(box, nil) returned non-nil")
	}
}

func TestNewDocumentAdapter_AppliesDefaults(t *testing.T) {
	t.Parallel()
	da := newDocForTest(t, &fakeDocDriver{})
	if got := da.StreamThreshold(); got != 1000 {
		t.Errorf("StreamThreshold() = %d, want 1000", got)
	}
	if got := da.SampleSize(); got != 100 {
		t.Errorf("SampleSize() = %d, want 100", got)
	}
}

func TestNewDocumentAdapter_HonorsOptions(t *testing.T) {
	t.Parallel()
	const wantStream = 500
	const wantSample = 250
	da := newDocForTest(t, &fakeDocDriver{},
		base.WithDocStreamThreshold(wantStream),
		base.WithDocSampleSize(wantSample),
	)
	if got := da.StreamThreshold(); got != wantStream {
		t.Errorf("StreamThreshold() = %d, want %d", got, wantStream)
	}
	if got := da.SampleSize(); got != wantSample {
		t.Errorf("SampleSize() = %d, want %d", got, wantSample)
	}
}

func TestNewDocumentAdapter_RejectsNonPositiveOptionValues(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		opts []base.DocumentOption
	}{
		{
			name: "zero_values",
			opts: []base.DocumentOption{
				base.WithDocStreamThreshold(0),
				base.WithDocSampleSize(0),
			},
		},
		{
			name: "negative_values",
			opts: []base.DocumentOption{
				base.WithDocStreamThreshold(-1),
				base.WithDocSampleSize(-100),
			},
		},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			da := newDocForTest(t, &fakeDocDriver{}, c.opts...)
			if got := da.StreamThreshold(); got != 1000 {
				t.Errorf("StreamThreshold() = %d, want 1000 (fallback)", got)
			}
			if got := da.SampleSize(); got != 100 {
				t.Errorf("SampleSize() = %d, want 100 (fallback)", got)
			}
		})
	}
}

func TestDocumentAdapter_WatchCancel_WithoutHookIsNoop(t *testing.T) {
	t.Parallel()
	da := newDocForTest(t, &fakeDocDriver{})
	stop := da.WatchCancel(context.Background(), "conn-noop")
	if stop == nil {
		t.Fatal("WatchCancel without hook returned nil stop")
	}
	stop()
}

func TestDocumentAdapter_WatchCancel_WithHookCallsKillOnTimeout(t *testing.T) {
	t.Parallel()
	rec := &recordingKill{}
	da := newDocForTest(t, &fakeDocDriver{}, base.WithDocCancelHook(rec.fn()))

	ctx, cancel := context.WithCancel(context.Background())
	stop := da.WatchCancel(ctx, "conn-doc-7")
	if stop == nil {
		t.Fatal("WatchCancel returned nil stop")
	}
	cancel()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && rec.calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	stop()

	if got := rec.calls.Load(); got != 1 {
		t.Fatalf("KillFunc fired %d times, want exactly 1", got)
	}
	if id, _ := rec.last.Load().(string); id != "conn-doc-7" {
		t.Errorf("KillFunc received connID=%q, want conn-doc-7", id)
	}
}

func TestDocumentAdapter_EmbedsBaseAdapter(t *testing.T) {
	t.Parallel()
	da := newDocForTest(t, &fakeDocDriver{})
	if da.BaseAdapter == nil {
		t.Fatal("DocumentAdapter.BaseAdapter is nil")
	}
	if got := da.AdapterID(); got != "document-test" {
		t.Errorf("promoted AdapterID() = %q, want document-test", got)
	}
}

func TestDocumentAdapter_DriverReturnsConstructionDriver(t *testing.T) {
	t.Parallel()
	drv := &fakeDocDriver{}
	da := newDocForTest(t, drv)
	got, ok := da.Driver().(*fakeDocDriver)
	if !ok || got != drv {
		t.Errorf("Driver() = %v, want %v", da.Driver(), drv)
	}
}
