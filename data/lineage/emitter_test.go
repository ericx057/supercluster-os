package lineage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

type captureSink struct {
	mu        sync.Mutex
	envelopes []Envelope
	err       error
	calls     int
}

func (c *captureSink) Append(_ context.Context, env Envelope) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.err != nil {
		return c.err
	}
	p := append([]byte(nil), env.Payload...)
	env.Payload = p
	c.envelopes = append(c.envelopes, env)
	return nil
}

func (c *captureSink) Envelopes() []Envelope {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Envelope, len(c.envelopes))
	copy(out, c.envelopes)
	return out
}

func (c *captureSink) CallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

type fakeEncoder struct {
	err     error
	payload []byte
}

func (f fakeEncoder) Encode(_ LinkRecord) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.payload, nil
}

func frozenClock(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func TestEmitter_Emit_HappyPath(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	want, err := rec.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	sink := &captureSink{}
	clock := fixedNow().Add(7 * time.Second)
	em := NewEmitter(sink, WithClock(frozenClock(clock)))
	if err := em.Emit(context.Background(), rec); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	envs := sink.Envelopes()
	if len(envs) != 1 {
		t.Fatalf("len(envs) = %d, want 1", len(envs))
	}
	env := envs[0]
	if env.Topic != TopicLineageLink {
		t.Fatalf("Topic = %q, want %q", env.Topic, TopicLineageLink)
	}
	if env.Tenant != rec.Tenant {
		t.Fatalf("Tenant = %q, want %q", env.Tenant, rec.Tenant)
	}
	if string(env.Payload) != string(want) {
		t.Fatalf("Payload mismatch:\n got=%s\nwant=%s", env.Payload, want)
	}
	if !env.Timestamp.Equal(clock.UTC()) {
		t.Fatalf("Timestamp = %v, want %v", env.Timestamp, clock.UTC())
	}
	if env.Timestamp.Location() != time.UTC {
		t.Fatalf("Timestamp.Location = %v, want UTC", env.Timestamp.Location())
	}
}

func TestEmitter_Emit_PropagatesEncodeError(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	sentinel := errors.New("encode boom")
	sink := &captureSink{}
	em := NewEmitter(sink, WithEncoder(fakeEncoder{err: sentinel}))
	err = em.Emit(context.Background(), rec)
	if err == nil {
		t.Fatalf("Emit: expected error, got nil")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("errors.Is = false, want true; err=%v", err)
	}
	if sink.CallCount() != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", sink.CallCount())
	}
}

func TestEmitter_Emit_PropagatesSinkError(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	sentinel := errors.New("sink boom")
	sink := &captureSink{err: sentinel}
	em := NewEmitter(sink)
	err = em.Emit(context.Background(), rec)
	if err == nil {
		t.Fatalf("Emit: expected error, got nil")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("errors.Is = false, want true; err=%v", err)
	}
	if sink.CallCount() != 1 {
		t.Fatalf("sink.CallCount = %d, want 1", sink.CallCount())
	}
}

func TestEmitter_Emit_HonorsContextCancellation(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	sink := &captureSink{}
	em := NewEmitter(sink)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = em.Emit(ctx, rec)
	if err == nil {
		t.Fatalf("Emit: expected ctx error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("errors.Is(ctx.Canceled) = false; err=%v", err)
	}
	if sink.CallCount() != 0 {
		t.Fatalf("sink.CallCount = %d, want 0 (sink should not be invoked)", sink.CallCount())
	}
}

func TestEmitter_Emit_RejectsZeroTenant(t *testing.T) {
	sink := &captureSink{}
	em := NewEmitter(sink)
	rec := LinkRecord{
		LinkID: validLinkID(),
		Tenant: "",
	}
	err := em.Emit(context.Background(), rec)
	if err == nil {
		t.Fatalf("Emit: expected error, got nil")
	}
	if !errors.Is(err, ErrInvalidLinkField) {
		t.Fatalf("errors.Is(ErrInvalidLinkField) = false; err=%v", err)
	}
	if sink.CallCount() != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", sink.CallCount())
	}
}

func TestEmitter_Emit_RejectsZeroLinkID(t *testing.T) {
	sink := &captureSink{}
	em := NewEmitter(sink)
	rec := LinkRecord{
		LinkID: "",
		Tenant: "tenant-a",
	}
	err := em.Emit(context.Background(), rec)
	if err == nil {
		t.Fatalf("Emit: expected error, got nil")
	}
	if !errors.Is(err, ErrInvalidLinkField) {
		t.Fatalf("errors.Is(ErrInvalidLinkField) = false; err=%v", err)
	}
	if sink.CallCount() != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", sink.CallCount())
	}
}

func TestEmit_RejectsZeroMutationResultID(t *testing.T) {
	sink := &captureSink{}
	em := NewEmitter(sink)
	rec := LinkRecord{
		LinkID:           validLinkID(),
		Tenant:           "tenant-a",
		MutationResultID: "",
		Timestamp:        fixedNow(),
	}
	err := em.Emit(context.Background(), rec)
	if err == nil {
		t.Fatalf("Emit: expected error, got nil")
	}
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("errors.Is(ErrInvalidResultID) = false; err=%v", err)
	}
	if sink.CallCount() != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", sink.CallCount())
	}
}

func TestEmit_RejectsZeroTimestamp(t *testing.T) {
	sink := &captureSink{}
	em := NewEmitter(sink)
	rec := LinkRecord{
		LinkID:           validLinkID(),
		Tenant:           "tenant-a",
		MutationResultID: ResultID(validLinkID()),
	}
	err := em.Emit(context.Background(), rec)
	if err == nil {
		t.Fatalf("Emit: expected error, got nil")
	}
	if !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("errors.Is(ErrInvalidTimestamp) = false; err=%v", err)
	}
	if sink.CallCount() != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", sink.CallCount())
	}
}

func TestEmitter_Emit_TimestampIsWallClock(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	sink := &captureSink{}
	base := fixedNow().Add(time.Hour)
	var i int
	em := NewEmitter(sink, WithClock(func() time.Time {
		ts := base.Add(time.Duration(i) * time.Second)
		i++
		return ts
	}))
	for n := 0; n < 2; n++ {
		if err := em.Emit(context.Background(), rec); err != nil {
			t.Fatalf("Emit %d: %v", n, err)
		}
	}
	envs := sink.Envelopes()
	if len(envs) != 2 {
		t.Fatalf("len(envs) = %d, want 2", len(envs))
	}
	if !envs[0].Timestamp.Before(envs[1].Timestamp) {
		t.Fatalf("expected envs[0].Timestamp < envs[1].Timestamp; got %v / %v", envs[0].Timestamp, envs[1].Timestamp)
	}
	if envs[0].Timestamp.Equal(rec.Timestamp) {
		t.Fatalf("envelope timestamp must not equal record timestamp")
	}
}

func TestNewEmitter_DefaultsClockToTimeNow(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	sink := &captureSink{}
	em := NewEmitter(sink)
	before := time.Now().UTC()
	if err := em.Emit(context.Background(), rec); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	after := time.Now().UTC()
	envs := sink.Envelopes()
	if len(envs) != 1 {
		t.Fatalf("len(envs) = %d, want 1", len(envs))
	}
	ts := envs[0].Timestamp
	if ts.Before(before) || ts.After(after) {
		t.Fatalf("Timestamp %v outside window [%v, %v]", ts, before, after)
	}
}

func TestEmitter_TopicConstantsMatch(t *testing.T) {
	if TopicLineageLink != audit.TopicLineageLink {
		t.Fatalf("TopicLineageLink mismatch: lineage=%q audit=%q", TopicLineageLink, audit.TopicLineageLink)
	}
	if TopicLineageLink != "data.lineage_link" {
		t.Fatalf("TopicLineageLink = %q, want %q", TopicLineageLink, "data.lineage_link")
	}
}

func TestEmitter_Emit_PayloadIsExactlyMarshalJSON(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	want, err := rec.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	sink := &captureSink{}
	em := NewEmitter(sink)
	if err := em.Emit(context.Background(), rec); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	envs := sink.Envelopes()
	if len(envs) != 1 {
		t.Fatalf("len(envs) = %d, want 1", len(envs))
	}
	if string(envs[0].Payload) != string(want) {
		t.Fatalf("payload mismatch:\n got=%s\nwant=%s", envs[0].Payload, want)
	}
	if len(envs[0].Payload) != len(want) {
		t.Fatalf("payload length = %d, want %d", len(envs[0].Payload), len(want))
	}
}

func TestEmitter_ConcurrentEmitsAllReachSink(t *testing.T) {
	t.Parallel()
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	sink := &captureSink{}
	em := NewEmitter(sink, WithClock(frozenClock(fixedNow())))

	const (
		goroutines    = 8
		perGoroutine  = 25
		expectedTotal = goroutines * perGoroutine
	)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				if err := em.Emit(context.Background(), rec); err != nil {
					t.Errorf("Emit: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := sink.CallCount(); got != expectedTotal {
		t.Fatalf("sink.CallCount = %d, want %d", got, expectedTotal)
	}
	if got := len(sink.Envelopes()); got != expectedTotal {
		t.Fatalf("len(envelopes) = %d, want %d", got, expectedTotal)
	}
}

func TestJSONPayloadEncoder_MatchesMarshalJSON(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	enc := jsonPayloadEncoder{}
	got, err := enc.Encode(rec)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	want, err := rec.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("encoder bytes mismatch:\n got=%s\nwant=%s", got, want)
	}
}
