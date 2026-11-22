package auditexport

import (
	"context"
	"errors"
	"testing"
	"time"
)

type temporaryFailurePutter struct {
	success  *fakePutter
	failures int
	attempts int
	cancel   context.CancelFunc
}

func (p *temporaryFailurePutter) Put(ctx context.Context, sk Sink, key string, body []byte) error {
	p.attempts++
	if p.attempts <= p.failures {
		if p.cancel != nil {
			p.cancel()
		}
		return errors.New("temporary storage outage")
	}
	return p.success.Put(ctx, sk, key, body)
}

func TestTemporaryOutageRetriesAndAdvancesAfterSuccess(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/retry")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	put := &temporaryFailurePutter{success: &fakePutter{}, failures: 2}
	e := newExporter(store, fakeSource{"acme": chain("acme", 2)}, put, "acme")
	e.Retries, e.Backoff = 2, time.Millisecond
	e.Tick(ctx)
	st, _, err := store.State(ctx, sk.Tenant, sk.ID)
	if err != nil || put.attempts != 3 || put.success.count() != 1 || st.Exported != 2 {
		t.Fatalf("recovery: attempts=%d uploads=%d cursor=%+v err=%v", put.attempts, put.success.count(), st, err)
	}
}

func TestCancellationDuringRetryRetainsReservedBatch(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/retry")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	put := &temporaryFailurePutter{success: &fakePutter{}, failures: 2, cancel: cancel}
	e := newExporter(store, fakeSource{"acme": chain("acme", 2)}, put, "acme")
	e.Retries, e.Backoff = 2, time.Hour
	e.Tick(cancelCtx)
	st, _, err := store.State(ctx, sk.Tenant, sk.ID)
	if err != nil || put.attempts != 1 || put.success.count() != 0 || st.Exported != 0 {
		t.Fatalf("cancelled delivery acknowledged: attempts=%d cursor=%+v err=%v", put.attempts, st, err)
	}
	recovered := &fakePutter{}
	newExporter(newTestStore(t, store.cli, "/retry"), fakeSource{}, recovered, "acme").Tick(ctx)
	if recovered.count() != 1 {
		t.Fatal("cancelled reserved batch not delivered after restart")
	}
}

func TestForeignTenantSourceCannotAdvanceDelivery(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/tenant-boundary")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	foreign := chain("other", 1)
	put := &fakePutter{}
	newExporter(store, fakeSource{"acme": foreign}, put, "acme").Tick(ctx)
	st, _, err := store.State(ctx, sk.Tenant, sk.ID)
	if err != nil || put.count() != 0 || st.Exported != 0 || st.LastError == "" {
		t.Fatalf("foreign audit delivery accepted: uploads=%d cursor=%+v err=%v", put.count(), st, err)
	}
	seen, err := store.delivered(ctx, sk)
	if err != nil || len(seen) != 0 {
		t.Fatalf("foreign delivery created receipts: %v %v", seen, err)
	}
}
