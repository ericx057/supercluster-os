package dispatcher

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestEtcdReservation_ExclusiveAcrossClients(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	a := NewEtcdIdempotency(newTestClient(t, ep), "ns", time.Hour).Reserving()
	b := NewEtcdIdempotency(newTestClient(t, ep), "ns", time.Hour).Reserving()
	if ok, err := a.Reserve(ctx, "t1", "k1"); err != nil || !ok {
		t.Fatalf("first reserve: ok=%v err=%v", ok, err)
	}
	if ok, err := b.Reserve(ctx, "t1", "k1"); err != nil || ok {
		t.Fatalf("second reserve must lose: ok=%v err=%v", ok, err)
	}
	if ok, _ := b.Reserve(ctx, "t2", "k1"); !ok {
		t.Fatal("reservations are per tenant")
	}
	a.Release(ctx, "t1", "k1")
	if ok, err := b.Reserve(ctx, "t1", "k1"); err != nil || !ok {
		t.Fatalf("reserve after release: ok=%v err=%v", ok, err)
	}
}

type fakeReserving struct {
	*InMemoryIdempotency
	held     bool
	released atomic.Int64
}

func (f *fakeReserving) Reserve(context.Context, string, string) (bool, error) { return !f.held, nil }
func (f *fakeReserving) Release(context.Context, string, string)               { f.released.Add(1) }

func dispatcherWithIdem(t *testing.T, h *testDispatcher, idem IdempotencyRegistry) *Dispatcher {
	t.Helper()
	d, err := NewDispatcher(h.writer, h.identity, h.shedder, h.resolver, h.outbox, idem,
		WithClock(h.clock), WithEventIDGen(h.eventID), WithDeadLetter(h.deadLet))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDispatch_HeldReservationRefusesMutation(t *testing.T) {
	h := newTestDispatcher(t)
	a := &retryableAdapter{id: "ra", version: "1"}
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: a, Connection: conn})
	d := dispatcherWithIdem(t, h, &fakeReserving{InMemoryIdempotency: NewIdempotencyRegistry(16, time.Minute), held: true})

	_, err := d.Dispatch(context.Background(), h.mutateReq("t1", "p1", "s1", "tbl", core.MutationVerbInsert, "idem-1"))
	if err == nil || !strings.Contains(err.Error(), "dispatch_in_doubt") {
		t.Fatalf("want dispatch_in_doubt, got %v", err)
	}
	if a.callCount() != 0 {
		t.Fatalf("adapter ran %d times under a held reservation", a.callCount())
	}
}

func TestDispatch_FailedMutationKeepsReservation(t *testing.T) {
	h := newTestDispatcher(t)
	a := &staticErrAdapter{id: "se", version: "1", err: core.New(core.PERMISSION_DENIED, "no")}
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: a, Connection: conn})
	reg := &fakeReserving{InMemoryIdempotency: NewIdempotencyRegistry(16, time.Minute)}
	d := dispatcherWithIdem(t, h, reg)

	_, err := d.Dispatch(context.Background(), h.mutateReq("t1", "p1", "s1", "tbl", core.MutationVerbInsert, "idem-1"))
	if err == nil {
		t.Fatal("adapter error must surface")
	}
	if IsInDoubt(err) {
		t.Fatal("a plain adapter error is not in doubt")
	}
	if reg.released.Load() != 0 {
		t.Fatalf("released %d times; an adapter error does not prove the write missed", reg.released.Load())
	}
}

func TestIsInDoubt(t *testing.T) {
	if !IsInDoubt(fmt.Errorf("wrap: %w", core.New(core.SOURCE_UNAVAILABLE, reasonInDoubt))) {
		t.Fatal("wrapped in-doubt not matched")
	}
	if IsInDoubt(core.New(core.SOURCE_UNAVAILABLE, "other")) {
		t.Fatal("matched on code alone")
	}
}
