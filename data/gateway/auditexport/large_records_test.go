package auditexport

import (
	"context"
	"strings"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

func TestEscapedRecordDoesNotPoisonEarlierBatch(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/large")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	large := audit.Envelope{Tenant: "acme", Payload: []byte(strings.Repeat("\\", 280000))}
	src := fakeSource{"acme": {{Tenant: "acme", Payload: []byte("small")}, large}}
	put := &fakePutter{}
	e := newExporter(store, src, put, "acme")
	e.Tick(ctx)
	if !strings.Contains(string(put.objects[sk.Bucket+"/"+ObjectKey(sk, 0, 0)]), `"payload":"small"`) {
		t.Fatal("large record blocked earlier small record")
	}
	e.Tick(ctx)
	if len(put.objects[sk.Bucket+"/"+ObjectKey(sk, 1, 1)]) < 560000 {
		t.Fatal("escaped large record never delivered")
	}
}

func TestLargePendingRecordReplaysExactBodyAfterRestart(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/large")
	sk := sink("acme", "export")
	if _, err := store.PutSink(ctx, sk); err != nil {
		t.Fatal(err)
	}
	src := fakeSource{"acme": {{Tenant: "acme", Payload: []byte(strings.Repeat("abcdefgh", 512000))}}}
	crashCtx, cancel := context.WithCancel(ctx)
	first := &fakePutter{after: cancel}
	newExporter(store, src, first, "acme").Tick(crashCtx)
	key := sk.Bucket + "/" + ObjectKey(sk, 0, 0)
	if len(first.objects[key]) < 4000000 {
		t.Fatal("large file record never delivered")
	}
	second := &fakePutter{}
	newExporter(store, fakeSource{}, second, "acme").Tick(ctx)
	if string(first.objects[key]) != string(second.objects[key]) {
		t.Fatal("large pending body changed after restart")
	}
	chunks, err := store.cli.Get(ctx, store.deliveryKey(sk, "chunks")+"/", clientv3.WithPrefix())
	if err != nil || len(chunks.Kvs) != 0 {
		t.Fatalf("completed chunks not removed: %v %v", len(chunks.Kvs), err)
	}
}
