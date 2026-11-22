package snowflake

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type recordingObserver struct {
	mu     sync.Mutex
	ops    []base.OpInfo
	spanID atomic.Int64
}

func (r *recordingObserver) RecordOp(_ context.Context, op base.OpInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := op
	if op.Attrs != nil {
		cp.Attrs = make(map[string]string, len(op.Attrs))
		for k, v := range op.Attrs {
			cp.Attrs[k] = v
		}
	}
	r.ops = append(r.ops, cp)
}

func (r *recordingObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	r.spanID.Add(1)
	return ctx, base.SpanCloserFunc(func() {})
}

func (r *recordingObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}

func (r *recordingObserver) snapshot() []base.OpInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]base.OpInfo, len(r.ops))
	copy(out, r.ops)
	return out
}

type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestResumeDetector_EmitsOnFirstResume(t *testing.T) {
	obs := &recordingObserver{}
	d := newResumeDetector(obs)
	d.NotifyResume(context.Background(), "src", "compute_wh")
	got := obs.snapshot()
	if len(got) != 1 {
		t.Fatalf("emits = %d, want 1", len(got))
	}
	op := got[0]
	if op.Operation != "warehouse_resumed" {
		t.Errorf("Operation = %q", op.Operation)
	}
	if op.AdapterID != "snowflake" {
		t.Errorf("AdapterID = %q", op.AdapterID)
	}
	if op.Source != "src" {
		t.Errorf("Source = %q", op.Source)
	}
	if op.Attrs["warehouse_name"] != "compute_wh" {
		t.Errorf("Attrs[warehouse_name] = %q", op.Attrs["warehouse_name"])
	}
}

func TestResumeDetector_CoalescesRapidDuplicates(t *testing.T) {
	obs := &recordingObserver{}
	clk := &manualClock{now: time.Unix(1_700_000_000, 0)}
	d := newResumeDetector(obs).withClock(clk)
	d.NotifyResume(context.Background(), "src", "wh1")
	clk.advance(5 * time.Second)
	d.NotifyResume(context.Background(), "src", "wh1")
	if got := obs.snapshot(); len(got) != 1 {
		t.Fatalf("rapid-duplicate emits = %d, want 1", len(got))
	}
}

func TestResumeDetector_EmitsAgainAfterCooldown(t *testing.T) {
	obs := &recordingObserver{}
	clk := &manualClock{now: time.Unix(1_700_000_000, 0)}
	d := newResumeDetector(obs).withClock(clk)
	d.NotifyResume(context.Background(), "src", "wh1")
	clk.advance(2 * resumeCoalesceWindow)
	d.NotifyResume(context.Background(), "src", "wh1")
	if got := obs.snapshot(); len(got) != 2 {
		t.Fatalf("post-cooldown emits = %d, want 2", len(got))
	}
}

func TestResumeDetector_DistinctWarehousesEmitSeparately(t *testing.T) {
	obs := &recordingObserver{}
	d := newResumeDetector(obs)
	d.NotifyResume(context.Background(), "src", "wh_a")
	d.NotifyResume(context.Background(), "src", "wh_b")
	got := obs.snapshot()
	if len(got) != 2 {
		t.Fatalf("distinct emits = %d, want 2", len(got))
	}
	seen := map[string]bool{}
	for _, op := range got {
		seen[op.Attrs["warehouse_name"]] = true
	}
	if !seen["wh_a"] || !seen["wh_b"] {
		t.Fatalf("missing warehouse emits, got %+v", got)
	}
}

func TestResumeDetector_ConcurrentSafe(t *testing.T) {
	obs := &recordingObserver{}
	d := newResumeDetector(obs)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.NotifyResume(context.Background(), "src", "wh_race")
		}()
	}
	wg.Wait()
	if got := obs.snapshot(); len(got) != 1 {
		t.Fatalf("concurrent emits = %d, want exactly 1", len(got))
	}
}

func TestResumeDetector_NilObserverIsNoOp(t *testing.T) {
	d := newResumeDetector(nil)
	d.NotifyResume(context.Background(), "src", "wh1")
}

func TestResumeDetector_EmptyWarehouseNameIgnored(t *testing.T) {
	obs := &recordingObserver{}
	d := newResumeDetector(obs)
	d.NotifyResume(context.Background(), "src", "")
	if got := obs.snapshot(); len(got) != 0 {
		t.Fatalf("empty warehouse name should not emit, got %d", len(got))
	}
}
