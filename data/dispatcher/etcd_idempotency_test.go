package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func startEmbeddedEtcd(t *testing.T) string {
	t.Helper()
	for attempt := 0; attempt < startEtcdAttempts; attempt++ {
		peerPort, clientPort := freeTCPPortPair(t)
		peerURL := fmt.Sprintf("http://127.0.0.1:%d", peerPort)
		clientURL := fmt.Sprintf("http://127.0.0.1:%d", clientPort)
		cfg := embed.NewConfig()
		cfg.Dir = t.TempDir()
		cfg.LogLevel = "error"
		peerU, err := url.Parse(peerURL)
		if err != nil {
			t.Fatalf("parse peer URL: %v", err)
		}
		clientU, err := url.Parse(clientURL)
		if err != nil {
			t.Fatalf("parse client URL: %v", err)
		}
		cfg.ListenPeerUrls = []url.URL{*peerU}
		cfg.AdvertisePeerUrls = []url.URL{*peerU}
		cfg.ListenClientUrls = []url.URL{*clientU}
		cfg.AdvertiseClientUrls = []url.URL{*clientU}
		cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
		e, err := embed.StartEtcd(cfg)
		if err != nil {
			if attempt < startEtcdAttempts-1 && isAddrInUse(err) {
				continue
			}
			t.Fatalf("StartEtcd: %v", err)
		}
		t.Cleanup(e.Close)
		select {
		case <-e.Server.ReadyNotify():
		case <-time.After(20 * time.Second):
			e.Server.Stop()
			t.Fatal("embedded etcd not ready within 20s")
		}
		return clientURL
	}
	t.Fatalf("embedded etcd would not bind a free port in %d attempts", startEtcdAttempts)
	return ""
}

const startEtcdAttempts = 5

func freeTCPPortPair(t *testing.T) (int, int) {
	t.Helper()
	a, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTCPPortPair: %v", err)
	}
	b, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		a.Close()
		t.Fatalf("freeTCPPortPair: %v", err)
	}
	pa := a.Addr().(*net.TCPAddr).Port
	pb := b.Addr().(*net.TCPAddr).Port
	a.Close()
	b.Close()
	return pa, pb
}

func isAddrInUse(err error) bool {
	return err != nil && strings.Contains(err.Error(), "address already in use")
}

func newTestClient(t *testing.T, endpoint string) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("clientv3.New: %v", err)
	}
	t.Cleanup(func() { cli.Close() })
	return cli
}

func TestEtcdIdempotency_StoreThenLookup_RoundTrips(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	r := NewEtcdIdempotency(newTestClient(t, ep), "ns", time.Hour)

	want := core.Result{
		ResultID:        "res-1",
		AdapterID:       "adapter-x",
		AdapterVersion:  "v9",
		RowCount:        42,
		BytesRead:       1024,
		ContentSHA256:   "deadbeef",
		Cursor:          "cursor-abc",
		Truncated:       true,
		Redacted:        true,
		RedactedColumns: []string{"ssn", "email"},
		Consistency:     core.ConsistencyStrong,
	}
	r.Store(ctx, "t1", "k1", want)
	got, ok, err := r.Lookup(ctx, "t1", "k1")
	if err != nil || !ok {
		t.Fatalf("Lookup after Store: ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Lookup = %+v want %+v", got, want)
	}
}

func TestEtcdIdempotency_EmptyKey_NoopAndMiss(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	r := NewEtcdIdempotency(newTestClient(t, ep), "ns", time.Hour)

	r.Store(ctx, "t1", "", core.Result{ResultID: "ignored"})
	got, ok, err := r.Lookup(ctx, "t1", "")
	if err != nil || ok {
		t.Fatalf("empty-key Lookup must miss cleanly: ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, core.Result{}) {
		t.Fatalf("empty-key miss must return zero Result: %+v", got)
	}
}

func TestEtcdIdempotency_Lookup_UnknownKey_Miss(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	r := NewEtcdIdempotency(newTestClient(t, ep), "ns", time.Hour)

	got, ok, err := r.Lookup(ctx, "t1", "never-stored")
	if err != nil || ok {
		t.Fatalf("unknown key must miss cleanly: ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, core.Result{}) {
		t.Fatalf("miss must return zero Result: %+v", got)
	}
}

func TestEtcdIdempotency_Store_AttachesLease(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	cli := newTestClient(t, ep)
	r := NewEtcdIdempotency(cli, "ns", time.Hour)

	r.Store(ctx, "t1", "k1", core.Result{ResultID: "r1"})
	resp, err := cli.Get(ctx, r.keyFor("t1", "k1"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("want 1 kv, got %d", len(resp.Kvs))
	}
	if resp.Kvs[0].Lease == 0 {
		t.Fatalf("Store must attach a lease (native TTL); Lease = 0")
	}
}

func TestEtcdIdempotency_Lookup_EtcdDown_FailsClosed(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	cli := newTestClient(t, ep)
	r := NewEtcdIdempotency(cli, "ns", time.Hour)
	cli.Close()

	_, ok, err := r.Lookup(context.Background(), "t1", "k1")
	if err == nil {
		t.Fatalf("Lookup against a down store must fail closed (non-nil error), got ok=%v", ok)
	}
	if ok {
		t.Fatalf("Lookup must never report a hit alongside an error")
	}
}

func TestEtcdIdempotency_Lookup_CorruptValue_FailsClosed(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	cli := newTestClient(t, ep)
	r := NewEtcdIdempotency(cli, "ns", time.Hour)

	if _, err := cli.Put(ctx, r.keyFor("t1", "k1"), "not-json"); err != nil {
		t.Fatalf("seed Put: %v", err)
	}
	_, ok, err := r.Lookup(ctx, "t1", "k1")
	if err == nil {
		t.Fatalf("corrupt value must fail closed (non-nil error), got ok=%v", ok)
	}
	if ok {
		t.Fatalf("Lookup must never report a hit alongside an error")
	}
}

func TestEtcdIdempotency_NewWithNonPositiveTTL_UsesDefault(t *testing.T) {
	r := NewEtcdIdempotency(nil, "ns", 0)
	if r.ttl != DefaultIdempotencyTTL {
		t.Fatalf("ttl = %v want %v", r.ttl, DefaultIdempotencyTTL)
	}
}

type fakeKV struct {
	clientv3.KV
	putErr error
}

func (f fakeKV) Put(context.Context, string, string, ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	if f.putErr != nil {
		return nil, f.putErr
	}
	return &clientv3.PutResponse{}, nil
}

type fakeLease struct {
	clientv3.Lease
	grantErr error
	gotTTL   int64
}

func (f *fakeLease) Grant(_ context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	f.gotTTL = ttl
	if f.grantErr != nil {
		return nil, f.grantErr
	}
	return &clientv3.LeaseGrantResponse{ID: 7}, nil
}

func TestEtcdIdempotency_Store_LeaseGrantFailureIsSwallowed(t *testing.T) {
	r := &EtcdIdempotency{kv: fakeKV{}, lease: &fakeLease{grantErr: errors.New("grant down")}, namespace: "ns", ttl: time.Hour}
	r.Store(context.Background(), "t1", "k1", core.Result{ResultID: "r1"})
}

func TestEtcdIdempotency_Store_PutFailureIsSwallowed(t *testing.T) {
	r := &EtcdIdempotency{kv: fakeKV{putErr: errors.New("put down")}, lease: &fakeLease{}, namespace: "ns", ttl: time.Hour}
	r.Store(context.Background(), "t1", "k1", core.Result{ResultID: "r1"})
}

func TestEtcdIdempotency_Store_SubSecondTTLFlooredToOne(t *testing.T) {
	lease := &fakeLease{}
	r := &EtcdIdempotency{kv: fakeKV{}, lease: lease, namespace: "ns", ttl: 500 * time.Millisecond}
	r.Store(context.Background(), "t1", "k1", core.Result{ResultID: "r1"})
	if lease.gotTTL != 1 {
		t.Fatalf("sub-second ttl must floor to 1 second, got %d", lease.gotTTL)
	}
}

type ctxAwareLease struct{ clientv3.Lease }

func (ctxAwareLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &clientv3.LeaseGrantResponse{ID: 7, TTL: ttl}, nil
}

type ctxAwareKV struct {
	clientv3.KV
	putCalled bool
}

func (k *ctxAwareKV) Put(ctx context.Context, _, _ string, _ ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k.putCalled = true
	return &clientv3.PutResponse{}, nil
}

func TestEtcdIdempotency_Store_DetachesRequestCancellation(t *testing.T) {
	kv := &ctxAwareKV{}
	r := &EtcdIdempotency{kv: kv, lease: ctxAwareLease{}, namespace: "ns", ttl: time.Hour}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r.Store(ctx, "t1", "k1", core.Result{ResultID: "r1"})
	if !kv.putCalled {
		t.Fatal("Store must persist despite a cancelled request ctx; Put was never called")
	}
}
