package lineage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func validMutationContext(t *testing.T) MutationContext {
	t.Helper()
	return MutationContext{
		LinkID:           validLinkID(),
		Tenant:           "tenant-a",
		MutationResultID: mustID(t),
		DerivedFrom:      []ResultID{mustID(t)},
		RowHashes:        nil,
		Source:           "finance_db",
		Operation:        "INSERT",
		Target:           "public.orders",
		Timestamp:        fixedNow(),
		Role:             RoleLineageRequirement{RequireLineage: false, RoleID: "analyst"},
	}
}

type flakyPutStore struct {
	inner  *InMemStore
	putErr error
	puts   atomic.Int64
}

func (f *flakyPutStore) Put(ctx context.Context, record LinkRecord) error {
	f.puts.Add(1)
	if f.putErr != nil {
		return f.putErr
	}
	return f.inner.Put(ctx, record)
}

func (f *flakyPutStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return f.inner.GetByLinkID(ctx, tenant, linkID)
}

func (f *flakyPutStore) Forward(ctx context.Context, tenant string, id ResultID) ([]LinkRecord, error) {
	return f.inner.Forward(ctx, tenant, id)
}

func (f *flakyPutStore) Backward(ctx context.Context, tenant string, id ResultID) ([]LinkRecord, error) {
	return f.inner.Backward(ctx, tenant, id)
}

func (f *flakyPutStore) ByRowHash(ctx context.Context, tenant, hash string) ([]LinkRecord, error) {
	return f.inner.ByRowHash(ctx, tenant, hash)
}

type serviceFixture struct {
	sink  *captureSink
	store *InMemStore
}

func newServiceFixture(t *testing.T) *serviceFixture {
	t.Helper()
	withFixedNow(t, fixedNow())
	return &serviceFixture{
		sink:  &captureSink{},
		store: NewInMemStore(),
	}
}

func TestNewService_DefaultsClockAndCaps(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: unexpected err = %v", err)
	}
	if svc == nil {
		t.Fatalf("svc = nil, want non-nil")
	}
}

func TestNewService_RejectsNilSink(t *testing.T) {
	store := NewInMemStore()
	svc, err := NewService(nil, store)
	if err == nil {
		t.Fatalf("NewService: expected error for nil sink, got nil")
	}
	if svc != nil {
		t.Fatalf("svc = %v, want nil", svc)
	}
}

func TestNewService_RejectsNilStore(t *testing.T) {
	sink := &captureSink{}
	svc, err := NewService(sink, nil)
	if err == nil {
		t.Fatalf("NewService: expected error for nil store, got nil")
	}
	if svc != nil {
		t.Fatalf("svc = %v, want nil", svc)
	}
}

func TestNewService_WithCustomClock(t *testing.T) {
	f := newServiceFixture(t)
	clock := fixedNow().Add(5 * time.Second)
	svc, err := NewService(f.sink, f.store, WithServiceClock(frozenClock(clock)))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.Timestamp = time.Time{}
	rec, err := svc.RecordMutation(context.Background(), mc)
	if err != nil {
		t.Fatalf("RecordMutation: %v", err)
	}
	if !rec.Timestamp.Equal(clock.UTC()) {
		t.Fatalf("rec.Timestamp = %v, want %v", rec.Timestamp, clock.UTC())
	}
}

func TestNewService_WithWalkLimits(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store, WithServiceWalkLimits(2, 50))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	seed := makeResultID(t, 100)
	link1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	link2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(link1.MutationResultID),
	)
	link3 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 3)),
		withMutationResultID(makeResultID(t, 3)),
		withDerivedFrom(link2.MutationResultID),
	)
	for _, rec := range []LinkRecord{link1, link2, link3} {
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("store.Put: %v", err)
		}
	}
	res, err := svc.Walk(context.Background(), link1.Tenant, seed, DirectionForward)
	if !errors.Is(err, ErrDepthExceeded) {
		t.Fatalf("Walk: expected ErrDepthExceeded, got %v", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
}

func TestService_RecordMutation_HappyPath(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	rec, err := svc.RecordMutation(context.Background(), mc)
	if err != nil {
		t.Fatalf("RecordMutation: %v", err)
	}
	if rec.LinkID != mc.LinkID {
		t.Fatalf("rec.LinkID = %q, want %q", rec.LinkID, mc.LinkID)
	}
	if rec.Tenant != mc.Tenant {
		t.Fatalf("rec.Tenant = %q, want %q", rec.Tenant, mc.Tenant)
	}
	if rec.MutationResultID != mc.MutationResultID {
		t.Fatalf("rec.MutationResultID mismatch")
	}
	if rec.Operation != mc.Operation {
		t.Fatalf("rec.Operation = %q, want %q", rec.Operation, mc.Operation)
	}
	if got := f.sink.CallCount(); got != 1 {
		t.Fatalf("sink.CallCount = %d, want 1", got)
	}
	envs := f.sink.Envelopes()
	if envs[0].Topic != TopicLineageLink {
		t.Fatalf("Topic = %q, want %q", envs[0].Topic, TopicLineageLink)
	}
	if envs[0].Tenant != mc.Tenant {
		t.Fatalf("Tenant = %q, want %q", envs[0].Tenant, mc.Tenant)
	}
	got, err := f.store.GetByLinkID(context.Background(), mc.Tenant, mc.LinkID)
	if err != nil {
		t.Fatalf("GetByLinkID: %v", err)
	}
	if got.LinkID != mc.LinkID {
		t.Fatalf("got.LinkID = %q, want %q", got.LinkID, mc.LinkID)
	}
}

func TestService_RecordMutation_DefaultsTimestampToClock(t *testing.T) {
	f := newServiceFixture(t)
	clock := fixedNow().Add(13 * time.Second)
	svc, err := NewService(f.sink, f.store, WithServiceClock(frozenClock(clock)))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.Timestamp = time.Time{}
	rec, err := svc.RecordMutation(context.Background(), mc)
	if err != nil {
		t.Fatalf("RecordMutation: %v", err)
	}
	if !rec.Timestamp.Equal(clock.UTC()) {
		t.Fatalf("rec.Timestamp = %v, want %v", rec.Timestamp, clock.UTC())
	}
	if rec.Timestamp.Location() != time.UTC {
		t.Fatalf("rec.Timestamp.Location = %v, want UTC", rec.Timestamp.Location())
	}
}

func TestService_RecordMutation_DeniedByPolicy_NoEmitNoStore(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.Role = RoleLineageRequirement{RequireLineage: true, RoleID: "compliance"}
	mc.DerivedFrom = nil
	_, err = svc.RecordMutation(context.Background(), mc)
	if err == nil {
		t.Fatalf("RecordMutation: expected error, got nil")
	}
	if !errors.Is(err, ErrLineageRequired) {
		t.Fatalf("errors.Is(ErrLineageRequired) = false; err=%v", err)
	}
	if got := f.sink.CallCount(); got != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", got)
	}
	if _, err := f.store.GetByLinkID(context.Background(), mc.Tenant, mc.LinkID); !errors.Is(err, ErrUnknownResultID) {
		t.Fatalf("expected ErrUnknownResultID; err=%v", err)
	}
}

func TestService_RecordMutation_PolicyPassesIfNotRequired(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.Role = RoleLineageRequirement{RequireLineage: false, RoleID: "analyst"}
	rec, err := svc.RecordMutation(context.Background(), mc)
	if err != nil {
		t.Fatalf("RecordMutation: %v", err)
	}
	if f.sink.CallCount() != 1 {
		t.Fatalf("sink.CallCount = %d, want 1", f.sink.CallCount())
	}
	got, err := f.store.GetByLinkID(context.Background(), mc.Tenant, rec.LinkID)
	if err != nil {
		t.Fatalf("GetByLinkID: %v", err)
	}
	if got.LinkID != rec.LinkID {
		t.Fatalf("got.LinkID = %q, want %q", got.LinkID, rec.LinkID)
	}
}

func TestService_RecordMutation_BadInputs_NoEmitNoStore(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.Tenant = ""
	_, err = svc.RecordMutation(context.Background(), mc)
	if err == nil {
		t.Fatalf("RecordMutation: expected error, got nil")
	}
	if !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("errors.Is(ErrInvalidTenant) = false; err=%v", err)
	}
	if got := f.sink.CallCount(); got != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", got)
	}
}

func TestService_RecordMutation_BadResultID_NoEmitNoStore(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.MutationResultID = ResultID("not-a-valid-uuid")
	_, err = svc.RecordMutation(context.Background(), mc)
	if err == nil {
		t.Fatalf("RecordMutation: expected error, got nil")
	}
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("errors.Is(ErrInvalidResultID) = false; err=%v", err)
	}
	if got := f.sink.CallCount(); got != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", got)
	}
}

func TestService_RecordMutation_EmitFails_StoreNotCalled(t *testing.T) {
	f := newServiceFixture(t)
	sentinel := errors.New("audit sink boom")
	f.sink.err = sentinel
	flaky := &flakyPutStore{inner: f.store}
	svc, err := NewService(f.sink, flaky)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	_, err = svc.RecordMutation(context.Background(), mc)
	if err == nil {
		t.Fatalf("RecordMutation: expected error, got nil")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("errors.Is(sentinel) = false; err=%v", err)
	}
	if got := flaky.puts.Load(); got != 0 {
		t.Fatalf("flakyPutStore.puts = %d, want 0 (store must not be called)", got)
	}
	if _, gerr := f.store.GetByLinkID(context.Background(), mc.Tenant, mc.LinkID); !errors.Is(gerr, ErrUnknownResultID) {
		t.Fatalf("expected ErrUnknownResultID after failed emit; got %v", gerr)
	}
}

func TestService_RecordMutation_StoreFails_EmitAlreadyHappened(t *testing.T) {
	f := newServiceFixture(t)
	storeErr := errors.New("store boom")
	flaky := &flakyPutStore{inner: f.store, putErr: storeErr}
	svc, err := NewService(f.sink, flaky)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	_, err = svc.RecordMutation(context.Background(), mc)
	if err == nil {
		t.Fatalf("RecordMutation: expected error, got nil")
	}
	if !errors.Is(err, storeErr) {
		t.Fatalf("errors.Is(storeErr) = false; err=%v", err)
	}
	if got := f.sink.CallCount(); got != 1 {
		t.Fatalf("sink.CallCount = %d, want 1 (emit must occur before store)", got)
	}
	if got := flaky.puts.Load(); got != 1 {
		t.Fatalf("flakyPutStore.puts = %d, want 1", got)
	}
}

func TestService_RecordMutation_Concurrent(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	const (
		goroutines   = 8
		perGoroutine = 25
		total        = goroutines * perGoroutine
	)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		gi := g
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				mc := validMutationContext(t)
				mc.LinkID = fmt.Sprintf("550e8400-e29b-41d4-a716-%04x%08x", gi, i)
				if _, err := svc.RecordMutation(context.Background(), mc); err != nil {
					t.Errorf("RecordMutation goroutine=%d i=%d: %v", gi, i, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := f.sink.CallCount(); got != total {
		t.Fatalf("sink.CallCount = %d, want %d", got, total)
	}
}

func TestService_RecordMutation_HonorsContextCancellation(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = svc.RecordMutation(ctx, mc)
	if err == nil {
		t.Fatalf("RecordMutation: expected ctx error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("errors.Is(ctx.Canceled) = false; err=%v", err)
	}
	if got := f.sink.CallCount(); got != 0 {
		t.Fatalf("sink.CallCount = %d, want 0", got)
	}
}

func TestService_Walk_DelegatesToWalker(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	seed := makeResultID(t, 100)
	link1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	link2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(link1.MutationResultID),
	)
	for _, rec := range []LinkRecord{link1, link2} {
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("store.Put: %v", err)
		}
	}
	res, err := svc.Walk(context.Background(), link1.Tenant, seed, DirectionForward)
	if err != nil {
		t.Fatalf("Walk: %v", err)
	}
	if got, want := len(res.Nodes), 2; got != want {
		t.Fatalf("len(Nodes) = %d, want %d", got, want)
	}
	if res.Direction != DirectionForward {
		t.Fatalf("Direction = %v, want forward", res.Direction)
	}
	if res.Seed != seed {
		t.Fatalf("Seed = %v, want %v", res.Seed, seed)
	}
	if res.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
}

func TestService_Forgotten_DelegatesToForgottenWalker(t *testing.T) {
	f := newServiceFixture(t)
	svc, err := NewService(f.sink, f.store)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	seed := makeResultID(t, 100)
	for i := 1; i <= 2; i++ {
		rec := newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(seed),
		)
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("store.Put: %v", err)
		}
	}
	res, err := svc.Forgotten(context.Background(), "tenant-a",
		[]ForgottenSeed{{ResultID: seed}})
	if err != nil {
		t.Fatalf("Forgotten: %v", err)
	}
	if got, want := len(res.Candidates), 2; got != want {
		t.Fatalf("len(Candidates) = %d, want %d", got, want)
	}
	if res.Tenant != "tenant-a" {
		t.Fatalf("Tenant = %q, want %q", res.Tenant, "tenant-a")
	}
	if res.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
}

func TestService_Options_AreAppliedDeterministically(t *testing.T) {
	f := newServiceFixture(t)
	clock := fixedNow().Add(42 * time.Second)
	svc, err := NewService(f.sink, f.store,
		WithServiceClock(frozenClock(clock)),
		WithServiceWalkLimits(1, 50),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	mc := validMutationContext(t)
	mc.Timestamp = time.Time{}
	rec, err := svc.RecordMutation(context.Background(), mc)
	if err != nil {
		t.Fatalf("RecordMutation: %v", err)
	}
	if !rec.Timestamp.Equal(clock.UTC()) {
		t.Fatalf("rec.Timestamp = %v, want %v", rec.Timestamp, clock.UTC())
	}
	seed := makeResultID(t, 200)
	link1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 50)),
		withMutationResultID(makeResultID(t, 50)),
		withDerivedFrom(seed),
	)
	link2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 51)),
		withMutationResultID(makeResultID(t, 51)),
		withDerivedFrom(link1.MutationResultID),
	)
	for _, r := range []LinkRecord{link1, link2} {
		if err := f.store.Put(context.Background(), r); err != nil {
			t.Fatalf("store.Put: %v", err)
		}
	}
	res, err := svc.Walk(context.Background(), link1.Tenant, seed, DirectionForward)
	if !errors.Is(err, ErrDepthExceeded) {
		t.Fatalf("Walk: expected ErrDepthExceeded, got %v", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
}
