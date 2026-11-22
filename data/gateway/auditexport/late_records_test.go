package auditexport

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

func TestLateAuditRecordIsExportedAfterRestart(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/review")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	b := audit.Envelope{Tenant: "acme", Timestamp: time.Unix(20, 0), Payload: []byte("B")}
	a := audit.Envelope{Tenant: "acme", Timestamp: time.Unix(10, 0), Payload: []byte("A")}
	src := fakeSource{"acme": {b}}
	put := &fakePutter{}
	newExporter(store, src, put, "acme").Tick(ctx)
	src["acme"] = []audit.Envelope{a, b}
	newExporter(store, src, put, "acme").Tick(ctx)
	aCount, bCount := 0, 0
	for _, body := range put.objects {
		aCount += strings.Count(string(body), `"payload":"A"`)
		bCount += strings.Count(string(body), `"payload":"B"`)
	}
	if aCount != 1 || bCount != 1 {
		t.Fatalf("deliveries A=%d B=%d, want one each", aCount, bCount)
	}
}

func TestPendingBatchSurvivesIndexReordering(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/review")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	b := audit.Envelope{Tenant: "acme", Payload: []byte("B")}
	a := audit.Envelope{Tenant: "acme", Payload: []byte("A")}
	src := fakeSource{"acme": {b}}
	crashCtx, cancel := context.WithCancel(ctx)
	first := &fakePutter{after: cancel}
	newExporter(store, src, first, "acme").Tick(crashCtx)
	src["acme"] = []audit.Envelope{a, b}
	second := &fakePutter{}
	e := newExporter(store, src, second, "acme")
	e.Tick(ctx)
	key := "acme-audit/" + ObjectKey(sk, 0, 0)
	if string(first.objects[key]) != string(second.objects[key]) {
		t.Fatal("pending batch changed after reordered source and restart")
	}
	e.Tick(ctx)
	if !strings.Contains(string(second.objects["acme-audit/"+ObjectKey(sk, 1, 1)]), `"payload":"A"`) {
		t.Fatal("late A not delivered after replay")
	}
}

func TestLegacyCursorReplaysHistoryWithoutReusingSequence(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/review")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	if ok, err := store.SaveState(ctx, sk, State{Exported: 5}, 0); err != nil || !ok {
		t.Fatalf("save legacy state: %v %v", ok, err)
	}
	put := &fakePutter{}
	newExporter(store, fakeSource{"acme": chain("acme", 2)}, put, "acme").Tick(ctx)
	if got := seqs(t, put.objects["acme-audit/"+ObjectKey(sk, 5, 6)]); len(got) != 2 || got[0] != 5 || got[1] != 6 {
		t.Fatalf("migration seqs=%v", got)
	}
	st, _, err := store.State(ctx, "acme", sk.ID)
	if err != nil || st.CursorVersion != 1 || st.Exported != 7 || st.Total != 7 {
		t.Fatalf("migration state=%+v err=%v", st, err)
	}
}

func TestDeleteSinkClearsDeliveryHistory(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/review")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	newExporter(store, fakeSource{"acme": chain("acme", 2)}, &fakePutter{}, "acme").Tick(ctx)
	if _, err := store.DeleteSink(ctx, sk.Tenant, sk.ID); err != nil {
		t.Fatal(err)
	}
	ids, err := store.delivered(ctx, sk)
	if err != nil || len(ids) != 0 {
		t.Fatalf("receipts survive deletion: %v %v", ids, err)
	}
}

func TestDestinationChangeCannotAcknowledgeOldBucketDelivery(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/review")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	changed := sk
	changed.Bucket = "new-audit-bucket"
	src := fakeSource{"acme": chain("acme", 2)}
	first := &fakePutter{after: func() {
		if _, err := store.PutSink(ctx, changed); err != nil {
			t.Fatal(err)
		}
	}}
	newExporter(store, src, first, "acme").Tick(ctx)
	st, _, err := store.State(ctx, sk.Tenant, sk.ID)
	if err != nil || st.Exported != 0 {
		t.Fatalf("old destination acknowledged: %+v %v", st, err)
	}
	second := &fakePutter{}
	newExporter(store, src, second, "acme").Tick(ctx)
	if len(second.objects[changed.Bucket+"/"+ObjectKey(changed, 0, 1)]) == 0 {
		t.Fatal("new bucket did not receive pending batch")
	}
}

func TestLateRecordBehindTheCursorIsStillExported(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/review")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	a := audit.Envelope{Tenant: "acme", Timestamp: time.Unix(10, 0), Payload: []byte("A")}
	b := audit.Envelope{Tenant: "acme", Timestamp: time.Unix(20, 0), Payload: []byte("B")}
	c := audit.Envelope{Tenant: "acme", Timestamp: time.Unix(30, 0), Payload: []byte("C")}
	src := fakeSource{"acme": {b, c}}
	put := &fakePutter{}
	e := newExporter(store, src, put, "acme")
	e.Tick(ctx)
	e.Tick(ctx)
	if st, _, err := store.State(ctx, "acme", sk.ID); err != nil || st.DeliveredPrefix != 2 {
		t.Fatalf("cursor not past B and C: %+v %v", st, err)
	}
	src["acme"] = []audit.Envelope{a, b, c}
	e.Tick(ctx)
	got := map[string]int{}
	for _, body := range put.objects {
		for _, p := range []string{"A", "B", "C"} {
			got[p] += strings.Count(string(body), `"payload":"`+p+`"`)
		}
	}
	if got["A"] != 1 || got["B"] != 1 || got["C"] != 1 {
		t.Fatalf("deliveries = %v, want one each", got)
	}
}
