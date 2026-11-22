package auditexport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestDamagedPendingDeliveryFailsClosedAndRecovers(t *testing.T) {
	for _, mode := range []string{"inline", "malformed_manifest", "chunk_digest", "chunk_aead", "missing_chunk"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			cli := startEtcd(t)
			store := newTestStore(t, cli, "/integrity")
			sk := sink("acme", "export")
			if _, err := store.PutSink(ctx, sk); err != nil {
				t.Fatal(err)
			}
			repeats := 1
			if strings.HasPrefix(mode, "chunk") || mode == "missing_chunk" {
				repeats = 50000
			}
			src := fakeSource{"acme": {{Tenant: "acme", Payload: []byte(strings.Repeat("private-payload-for-integrity-check", repeats))}}}
			crashCtx, cancel := context.WithCancel(ctx)
			first := &fakePutter{after: cancel}
			newExporter(store, src, first, "acme").Tick(crashCtx)
			objectKey := sk.Bucket + "/" + ObjectKey(sk, 0, 0)
			if len(first.objects[objectKey]) == 0 {
				t.Fatal("initial batch was not uploaded")
			}

			pendingKey := store.deliveryKey(sk, "pending")
			original, err := cli.Get(ctx, pendingKey)
			if err != nil || len(original.Kvs) != 1 {
				t.Fatalf("pending manifest missing: %v", err)
			}
			manifestBytes := bytes.Clone(original.Kvs[0].Value)
			var manifest pendingBatch
			if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
				t.Fatal(err)
			}
			chunkKey := ""
			var chunkBytes []byte
			if manifest.Chunks > 0 {
				chunkKey = fmt.Sprintf("%s%08d", store.chunkPrefix(sk, manifest), 0)
				chunk, err := cli.Get(ctx, chunkKey)
				if err != nil || len(chunk.Kvs) != 1 {
					t.Fatalf("chunk missing before corruption: %v", err)
				}
				chunkBytes = bytes.Clone(chunk.Kvs[0].Value)
			}
			putBytes := func(key string, body []byte) {
				t.Helper()
				if _, err := cli.Put(ctx, key, string(body)); err != nil {
					t.Fatal(err)
				}
			}
			switch mode {
			case "inline":
				manifest.Body[0] ^= 1
				damaged, err := json.Marshal(manifest)
				if err != nil {
					t.Fatal(err)
				}
				putBytes(pendingKey, damaged)
			case "malformed_manifest":
				putBytes(pendingKey, []byte("{"))
			case "chunk_digest", "chunk_aead":
				damaged := bytes.Clone(chunkBytes)
				damaged[0] ^= 1
				putBytes(chunkKey, damaged)
				if mode == "chunk_aead" {
					var body []byte
					for i := 0; i < manifest.Chunks; i++ {
						r, err := cli.Get(ctx, fmt.Sprintf("%s%08d", store.chunkPrefix(sk, manifest), i))
						if err != nil || len(r.Kvs) != 1 {
							t.Fatalf("read modified chunks: %v", err)
						}
						body = append(body, r.Kvs[0].Value...)
					}
					oldPrefix := store.chunkPrefix(sk, manifest)
					manifest.BodyHash = fmt.Sprintf("%x", sha256.Sum256(body))
					for i := 0; i < manifest.Chunks; i++ {
						r, err := cli.Get(ctx, fmt.Sprintf("%s%08d", oldPrefix, i))
						if err != nil {
							t.Fatal(err)
						}
						putBytes(fmt.Sprintf("%s%08d", store.chunkPrefix(sk, manifest), i), r.Kvs[0].Value)
					}
					damagedManifest, err := json.Marshal(manifest)
					if err != nil {
						t.Fatal(err)
					}
					putBytes(pendingKey, damagedManifest)
				}
			case "missing_chunk":
				if _, err := cli.Delete(ctx, chunkKey); err != nil {
					t.Fatal(err)
				}
			}

			rejected := &fakePutter{}
			newExporter(newTestStore(t, cli, "/integrity"), fakeSource{}, rejected, "acme").Tick(ctx)
			st, _, err := store.State(ctx, sk.Tenant, sk.ID)
			if err != nil || st.Exported != 0 || rejected.count() != 0 {
				t.Fatalf("damaged pending was acknowledged: state=%+v puts=%d err=%v", st, rejected.count(), err)
			}
			seen, err := store.delivered(ctx, sk)
			if err != nil || len(seen) != 0 {
				t.Fatalf("damaged pending created receipts: %v %v", seen, err)
			}
			stillPending, err := cli.Get(ctx, pendingKey)
			if err != nil || len(stillPending.Kvs) != 1 {
				t.Fatalf("damaged pending discarded: %v", err)
			}

			putBytes(pendingKey, manifestBytes)
			if chunkKey != "" {
				putBytes(chunkKey, chunkBytes)
			}
			recovered := &fakePutter{}
			newExporter(newTestStore(t, cli, "/integrity"), fakeSource{}, recovered, "acme").Tick(ctx)
			if !bytes.Equal(first.objects[objectKey], recovered.objects[objectKey]) {
				t.Fatal("restored pending did not replay exact original body")
			}
			st, _, err = store.State(ctx, sk.Tenant, sk.ID)
			if err != nil || st.Exported != 1 {
				t.Fatalf("recovered cursor=%+v err=%v", st, err)
			}
		})
	}
}

type passthroughEncryptor struct{}

func (passthroughEncryptor) EncryptEvent(_ context.Context, _ string, body []byte) ([]byte, []byte, error) {
	return bytes.Clone(body), nil, nil
}
func (passthroughEncryptor) DecryptEvent(_ context.Context, _ string, body, _ []byte) ([]byte, error) {
	return bytes.Clone(body), nil
}
func (passthroughEncryptor) IsNoop() bool { return true }

func TestStoreRefusesNoopEncryptorAndMissingClient(t *testing.T) {
	cli := startEtcd(t)
	if _, err := NewStore(cli, "/integrity", passthroughEncryptor{}); err == nil {
		t.Fatal("plaintext noop store accepted")
	}
	if _, err := NewStore(nil, "/integrity", newTestStore(t, cli, "/real").enc); err == nil {
		t.Fatal("missing client accepted")
	}
}
