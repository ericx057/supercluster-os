package audit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type panicScanner struct{}

func (panicScanner) Scan(_ []byte) error {
	panic("audit: scanner must NOT be called when skew gate refuses the write")
}

type panicSink struct{}

func (panicSink) Append(_ context.Context, _ Envelope) error {
	panic("audit: sink.Append must NOT be called when skew gate refuses the write")
}

type stuckRef struct {
	offset time.Duration
	err    error
}

func (r stuckRef) Now(_ context.Context) (time.Time, error) {
	if r.err != nil {
		return time.Time{}, r.err
	}
	return time.Now().Add(r.offset), nil
}

func healthyGate(t *testing.T) *SkewGate {
	t.Helper()
	g := NewSkewGate(SystemClock{}, stuckRef{offset: 1 * time.Millisecond}, DefaultSkewThreshold)
	if g == nil {
		t.Fatal("healthyGate: NewSkewGate returned nil")
	}
	if err := g.Sample(context.Background()); err != nil {
		t.Fatalf("healthyGate: Sample returned unexpected error: %v", err)
	}
	if !g.Healthy() {
		t.Fatal("healthyGate: gate not Healthy after under-threshold sample")
	}
	return g
}

func unhealthyGate(t *testing.T) *SkewGate {
	t.Helper()
	g := NewSkewGate(SystemClock{}, stuckRef{offset: 5 * time.Second}, DefaultSkewThreshold)
	if g == nil {
		t.Fatal("unhealthyGate: NewSkewGate returned nil")
	}
	_ = g.Sample(context.Background())
	if g.Healthy() {
		t.Fatal("unhealthyGate: gate still Healthy after over-threshold sample")
	}
	return g
}

func TestChainWriter_NoSkewGate_BackCompat(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor())
	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent without skew gate: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope without skew gate; got %d", len(envs))
	}
	if envs[0].Topic != TopicDataIntent {
		t.Errorf("envelope topic: got %q, want %q", envs[0].Topic, TopicDataIntent)
	}
}

func TestChainWriter_HealthySkewGate_WritesSucceed(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := healthyGate(t)
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor(),
		WithSkewGate(g))

	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent with healthy gate: %v", err)
	}
	if err := w.WriteResult(context.Background(), sampleResult()); err != nil {
		t.Fatalf("WriteResult with healthy gate: %v", err)
	}
	if err := w.WriteDenied(context.Background(), sampleDenied()); err != nil {
		t.Fatalf("WriteDenied with healthy gate: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 3 {
		t.Fatalf("expected 3 envelopes; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_WriteIntentSkipsScanner(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := unhealthyGate(t)
	w := NewChainWriter(sink, panicScanner{}, newNoopEncryptor(),
		WithSkewGate(g))

	err := w.WriteIntent(context.Background(), sampleIntent())
	if err == nil {
		t.Fatal("WriteIntent with unhealthy gate: expected error, got nil")
	}

	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *core.Error; got %T: %v", err, err)
	}
	if cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR; got %v", cerr.Code)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("sink must NOT receive envelope when skew gate refuses; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_WriteResultSkipsScanner(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := unhealthyGate(t)
	w := NewChainWriter(sink, panicScanner{}, newNoopEncryptor(),
		WithSkewGate(g))

	err := w.WriteResult(context.Background(), sampleResult())
	if err == nil {
		t.Fatal("WriteResult with unhealthy gate: expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected *core.Error INTERNAL_ERROR; got %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("sink must not receive envelope; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_WriteDeniedSkipsScanner(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := unhealthyGate(t)
	w := NewChainWriter(sink, panicScanner{}, newNoopEncryptor(),
		WithSkewGate(g))

	err := w.WriteDenied(context.Background(), sampleDenied())
	if err == nil {
		t.Fatal("WriteDenied with unhealthy gate: expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected *core.Error INTERNAL_ERROR; got %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("sink must not receive envelope; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_WriteSourceRegisteredSkipsScanner(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := unhealthyGate(t)
	w := NewChainWriter(sink, panicScanner{}, newNoopEncryptor(),
		WithSkewGate(g)).(SourceWriter)

	ev := SourceRegisteredEvent{
		EventID:   "01HXAA000000000000000000SR",
		TenantID:  "tenant-a",
		SourceID:  "src-1",
		Timestamp: time.Now(),
	}
	err := w.WriteSourceRegistered(context.Background(), ev)
	if err == nil {
		t.Fatal("WriteSourceRegistered with unhealthy gate: expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected *core.Error INTERNAL_ERROR; got %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("sink must not receive envelope; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_WriteSourceUpdatedSkipsScanner(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := unhealthyGate(t)
	w := NewChainWriter(sink, panicScanner{}, newNoopEncryptor(),
		WithSkewGate(g)).(SourceWriter)

	ev := SourceUpdatedEvent{
		EventID:   "01HXAA000000000000000000SU",
		TenantID:  "tenant-a",
		SourceID:  "src-1",
		Timestamp: time.Now(),
	}
	err := w.WriteSourceUpdated(context.Background(), ev)
	if err == nil {
		t.Fatal("WriteSourceUpdated with unhealthy gate: expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected *core.Error INTERNAL_ERROR; got %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("sink must not receive envelope; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_WriteSourceRemovedSkipsScanner(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	g := unhealthyGate(t)
	w := NewChainWriter(sink, panicScanner{}, newNoopEncryptor(),
		WithSkewGate(g)).(SourceWriter)

	ev := SourceRemovedEvent{
		EventID:   "01HXAA000000000000000000SX",
		TenantID:  "tenant-a",
		SourceID:  "src-1",
		Timestamp: time.Now(),
	}
	err := w.WriteSourceRemoved(context.Background(), ev)
	if err == nil {
		t.Fatal("WriteSourceRemoved with unhealthy gate: expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected *core.Error INTERNAL_ERROR; got %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("sink must not receive envelope; got %d", len(envs))
	}
}

func TestChainWriter_UnhealthyGate_SinkNotInvoked(t *testing.T) {
	t.Parallel()
	g := unhealthyGate(t)
	w := NewChainWriter(panicSink{}, NewContentScanner(), newNoopEncryptor(),
		WithSkewGate(g))

	err := w.WriteIntent(context.Background(), sampleIntent())
	if err == nil {
		t.Fatal("WriteIntent with unhealthy gate: expected error, got nil")
	}
}

func TestChainWriter_NilSkewGate_NoPanic(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("WithSkewGate(nil): unexpected panic: %v", r)
		}
	}()
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor(),
		WithSkewGate(nil))
	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent with nil skew gate: %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 1 {
		t.Errorf("expected 1 envelope with nil skew gate; got %d", len(envs))
	}
}

func TestChainWriter_GateRecovery_WritesResume(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	ref := &fakeRef{base: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
	clk := &fixedClock{t: ref.base}
	g := NewSkewGate(clk, ref, DefaultSkewThreshold)
	if g == nil {
		t.Fatal("NewSkewGate returned nil")
	}
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor(),
		WithSkewGate(g))

	ref.setSkew(500 * time.Millisecond)
	_ = g.Sample(context.Background())
	if g.Healthy() {
		t.Fatal("expected gate Unhealthy")
	}
	if err := w.WriteIntent(context.Background(), sampleIntent()); err == nil {
		t.Error("expected write to fail while gate Unhealthy")
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Errorf("expected 0 envelopes while Unhealthy; got %d", len(envs))
	}

	ref.setSkew(10 * time.Millisecond)
	if err := g.Sample(context.Background()); err != nil {
		t.Fatalf("recovery sample: %v", err)
	}
	if !g.Healthy() {
		t.Fatal("expected gate Healthy after recovery sample")
	}
	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent after recovery: %v", err)
	}
	if envs := sink.snapshot(); len(envs) != 1 {
		t.Errorf("expected 1 envelope after recovery; got %d", len(envs))
	}
}
