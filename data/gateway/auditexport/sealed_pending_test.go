package auditexport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestPendingBodiesAreEncryptedAndReplayAcrossStoreRestart(t *testing.T) {
	for _, repeats := range []int{1, 50000} {
		t.Run(fmt.Sprint(repeats), func(t *testing.T) {
			ctx := context.Background()
			cli := startEtcd(t)
			store := newTestStore(t, cli, "/sealed")
			sk := sink("acme", "export")
			if _, err := store.PutSink(ctx, sk); err != nil {
				t.Fatal(err)
			}
			marker := "SYNTHETIC_PRIVATE_AUDIT_PAYLOAD_abcdefg"
			src := fakeSource{"acme": {{Tenant: "acme", Payload: []byte(strings.Repeat(marker, repeats))}}}
			crashCtx, cancel := context.WithCancel(ctx)
			first := &fakePutter{after: cancel}
			newExporter(store, src, first, "acme").Tick(crashCtx)
			key := sk.Bucket + "/" + ObjectKey(sk, 0, 0)
			if len(first.objects[key]) == 0 {
				t.Fatal("no initial delivery")
			}
			raw, err := cli.Get(ctx, store.prefix, clientv3.WithPrefix())
			if err != nil {
				t.Fatal(err)
			}
			for _, kv := range raw.Kvs {
				if bytes.Contains(kv.Value, []byte(marker)) {
					t.Fatal("plaintext payload in etcd")
				}
				if string(kv.Key) == store.deliveryKey(sk, "pending") {
					var manifest pendingBatch
					if err := json.Unmarshal(kv.Value, &manifest); err != nil {
						t.Fatal(err)
					}
					if len(manifest.WrappedDEK) == 0 || bytes.Contains(manifest.Body, []byte(marker)) {
						t.Fatal("pending manifest stores unsealed body")
					}
				}
			}
			second := &fakePutter{}
			newExporter(newTestStore(t, cli, "/sealed"), fakeSource{}, second, "acme").Tick(ctx)
			if !bytes.Equal(first.objects[key], second.objects[key]) {
				t.Fatal("sealed replay differs from original upload")
			}
		})
	}
}

func TestStoreRefusesMissingEncryptor(t *testing.T) {
	if _, err := NewStore(startEtcd(t), "/sealed", nil); err == nil {
		t.Fatal("store accepted plaintext pending bodies")
	}
}
