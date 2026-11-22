package auditexport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	ststypes "github.com/aws/aws-sdk-go-v2/service/sts/types"
	"github.com/prometheus/client_golang/prometheus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

func startEtcd(t *testing.T) *clientv3.Client {
	t.Helper()
	for attempt := 0; attempt < 5; attempt++ {
		a, _ := net.Listen("tcp", "127.0.0.1:0")
		b, _ := net.Listen("tcp", "127.0.0.1:0")
		peer, _ := url.Parse(fmt.Sprintf("http://%s", a.Addr()))
		client, _ := url.Parse(fmt.Sprintf("http://%s", b.Addr()))
		a.Close()
		b.Close()
		cfg := embed.NewConfig()
		cfg.Dir = t.TempDir()
		cfg.LogLevel = "error"
		cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{*peer}, []url.URL{*peer}
		cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{*client}, []url.URL{*client}
		cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
		e, err := embed.StartEtcd(cfg)
		if err != nil {
			if strings.Contains(err.Error(), "address already in use") {
				continue
			}
			t.Fatalf("StartEtcd: %v", err)
		}
		t.Cleanup(e.Close)
		select {
		case <-e.Server.ReadyNotify():
		case <-time.After(20 * time.Second):
			t.Fatal("embedded etcd not ready")
		}
		cli, err := clientv3.New(clientv3.Config{Endpoints: []string{client.String()}, DialTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cli.Close() })
		return cli
	}
	t.Fatal("embedded etcd would not bind")
	return nil
}

func newTestStore(t *testing.T, cli *clientv3.Client, namespace string) *Store {
	t.Helper()
	enc, err := audit.NewCipherEncryptor(audit.NewStaticMasterKey(bytes.Repeat([]byte{42}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewStore(cli, namespace, enc)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

type fakeSource map[string][]audit.Envelope

func (f fakeSource) EachEnvelope(_ context.Context, tenant string, fn func(int, audit.Envelope) bool) error {
	for i, env := range f[tenant] {
		if !fn(i, env) {
			return nil
		}
	}
	return nil
}

func (f fakeSource) EachRecord(_ context.Context, tenant string, fn func(string, audit.Envelope) bool) error {
	for _, env := range f[tenant] {
		b, _ := json.Marshal(env)
		if !fn(fmt.Sprintf("%x", sha256.Sum256(b)), env) {
			return nil
		}
	}
	return nil
}

type positionedSource struct {
	fakeSource
	seen []int
}

func (p *positionedSource) EachRecordFrom(_ context.Context, tenant string, from int, fn func(string, audit.Envelope) bool) error {
	envs := p.fakeSource[tenant]
	for i := from; i < len(envs); i++ {
		p.seen = append(p.seen, i)
		if !fn(fmt.Sprintf("p/%d", i), envs[i]) {
			return nil
		}
	}
	return nil
}

func (p *positionedSource) CountFrom(_ context.Context, tenant string, from int) (int, error) {
	return max(len(p.fakeSource[tenant])-from, 0), nil
}

func chain(tenant string, n int) []audit.Envelope {
	out := make([]audit.Envelope, n)
	for i := range out {
		out[i] = audit.Envelope{Topic: audit.TopicDataResult, Tenant: tenant,
			Timestamp: time.Date(2026, 10, 6, 0, 0, i, 0, time.UTC), Payload: []byte(fmt.Sprintf("read n=%d", i))}
	}
	return out
}

type fakePutter struct {
	mu      sync.Mutex
	fail    error
	objects map[string][]byte
	after   func()
}

func (p *fakePutter) Put(_ context.Context, s Sink, key string, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail != nil {
		return p.fail
	}
	if p.objects == nil {
		p.objects = map[string][]byte{}
	}
	p.objects[s.Bucket+"/"+key] = append([]byte(nil), body...)
	if p.after != nil {
		p.after()
	}
	return nil
}

func (p *fakePutter) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.objects)
}

type allowAll struct{}

func (allowAll) TryClaim(string, string) (func(), bool) { return func() {}, true }

func sink(tenant, id string) Sink {
	return Sink{ID: id, Tenant: tenant, Bucket: "acme-audit", Prefix: "gw", Region: "us-east-1",
		RoleARN: "arn:aws:iam::123456789012:role/audit-export", ExternalID: "ext-" + tenant}
}

func newExporter(store *Store, src Source, put Putter, tenant string) *Exporter {
	e := NewExporter(store, allowAll{}, put, tenant)
	e.Source, e.Retries, e.Backoff = src, 1, time.Millisecond
	return e
}

func seqs(t *testing.T, body []byte) []int64 {
	t.Helper()
	var out []int64
	sc := bufio.NewScanner(bytes.NewReader(body))
	for sc.Scan() {
		var l line
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			t.Fatalf("line is not JSON: %v", err)
		}
		out = append(out, l.Seq)
	}
	return out
}

func gather(t *testing.T, e *Exporter, name string) float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(e.Collectors()...)
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	sum := 0.0
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			sum += m.GetCounter().GetValue() + m.GetGauge().GetValue()
		}
	}
	return sum
}

func TestValidateRefusesWildcardsAndMalformedFields(t *testing.T) {
	if err := sink("acme", "s3-main").Validate(); err != nil {
		t.Fatalf("valid sink refused: %v", err)
	}
	cases := map[string]func(*Sink){
		"wildcard role":    func(s *Sink) { s.RoleARN = "arn:aws:iam::123456789012:role/*" },
		"wildcard bucket":  func(s *Sink) { s.Bucket = "acme-*" },
		"wildcard prefix":  func(s *Sink) { s.Prefix = "logs/?" },
		"user not role":    func(s *Sink) { s.RoleARN = "arn:aws:iam::123456789012:user/bob" },
		"short account":    func(s *Sink) { s.RoleARN = "arn:aws:iam::1234:role/x" },
		"bucket uppercase": func(s *Sink) { s.Bucket = "Acme" },
		"bucket dots":      func(s *Sink) { s.Bucket = "a..b" },
		"bad region":       func(s *Sink) { s.Region = "mars" },
		"absolute prefix":  func(s *Sink) { s.Prefix = "/x" },
		"traversal prefix": func(s *Sink) { s.Prefix = "a/../b" },
		"bad id":           func(s *Sink) { s.ID = "A" },
		"no tenant":        func(s *Sink) { s.Tenant = "" },
	}
	for name, mut := range cases {
		s := sink("acme", "s3-main")
		mut(&s)
		if err := s.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestObjectKeySortsBySeq(t *testing.T) {
	got := ObjectKey(sink("acme", "s3-main"), 0, 41)
	if got != "gw/acme/00000000000000000000-00000000000000000041.jsonl" {
		t.Fatalf("key = %q", got)
	}
}

func TestFailedPutDoesNotAdvanceCursor(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	if _, err := store.PutSink(ctx, s); err != nil {
		t.Fatal(err)
	}
	put := &fakePutter{fail: errors.New("AccessDenied")}
	e := newExporter(store, fakeSource{"acme": chain("acme", 5)}, put, "acme")

	e.Tick(ctx)
	st, _, _ := store.State(ctx, "acme", s.ID)
	if st.Exported != 0 || st.Total != 5 || !strings.Contains(st.LastError, "AccessDenied") || st.LastErrorAt.IsZero() {
		t.Fatalf("after a failed put: %+v", st)
	}
	if got := gather(t, e, "gateway_audit_export_batches_total"); got != 1 {
		t.Fatalf("error batches = %v", got)
	}

	put.fail = nil
	e.Tick(ctx)
	st, _, _ = store.State(ctx, "acme", s.ID)
	if st.Exported != 5 || st.LastExportAt.IsZero() {
		t.Fatalf("after recovery: %+v", st)
	}
	body := put.objects["acme-audit/"+ObjectKey(s, 0, 4)]
	if got := seqs(t, body); fmt.Sprint(got) != "[0 1 2 3 4]" {
		t.Fatalf("seqs = %v", got)
	}
}

func TestRedeliveryAfterCrashKeepsSequenceNumbers(t *testing.T) {
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	if _, err := store.PutSink(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	src := fakeSource{"acme": chain("acme", 3)}

	ctx, crash := context.WithCancel(context.Background())
	first := &fakePutter{after: crash}
	newExporter(store, src, first, "acme").Tick(ctx)
	if st, _, _ := store.State(context.Background(), "acme", s.ID); st.Exported != 0 {
		t.Fatalf("cursor advanced across the crash: %+v", st)
	}

	src["acme"] = chain("acme", 4)
	second := &fakePutter{}
	newExporter(store, src, second, "acme").Tick(context.Background())

	a := seqs(t, first.objects["acme-audit/"+ObjectKey(s, 0, 2)])
	b := seqs(t, second.objects["acme-audit/"+ObjectKey(s, 0, 2)])
	if fmt.Sprint(a) != "[0 1 2]" || fmt.Sprint(b[:3]) != fmt.Sprint(a) {
		t.Fatalf("re-sent seqs differ: first %v, redelivery %v", a, b)
	}
}

func TestSinksAndExportsAreTenantIsolated(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	for _, s := range []Sink{sink("acme", "s3-main"), sink("globex", "s3-main")} {
		if _, err := store.PutSink(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := store.Sinks(ctx, "acme"); len(got) != 1 || got[0].Tenant != "acme" {
		t.Fatalf("acme sees %+v", got)
	}
	put := &fakePutter{}
	src := fakeSource{"acme": chain("acme", 2), "globex": chain("globex", 2)}
	newExporter(store, src, put, "acme").Tick(ctx)
	if put.count() != 1 {
		t.Fatalf("single-tenant exporter wrote %d objects", put.count())
	}
	for key, body := range put.objects {
		if !strings.Contains(key, "/acme/") || bytes.Contains(body, []byte("globex")) {
			t.Fatalf("foreign tenant leaked into %s", key)
		}
	}
	if st, _, _ := store.State(ctx, "globex", "s3-main"); st.Exported != 0 {
		t.Fatalf("globex cursor moved: %+v", st)
	}
	if ok, _ := store.DeleteSink(ctx, "globex", "missing"); ok {
		t.Fatal("deleted a sink that does not exist")
	}
}

func TestDeletedSinkCursorIsNotRevived(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	_, _ = store.PutSink(ctx, s)
	_, rev, _ := store.State(ctx, "acme", s.ID)
	if ok, _ := store.DeleteSink(ctx, "acme", s.ID); !ok {
		t.Fatal("delete")
	}
	if ok, _ := store.SaveState(ctx, s, State{Exported: 9}, rev); ok {
		t.Fatal("a cursor was written for a deleted sink")
	}
}

func TestPassReadsOnlyAfterTheCursor(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	if _, err := store.PutSink(ctx, s); err != nil {
		t.Fatal(err)
	}
	src := &positionedSource{fakeSource: fakeSource{"acme": chain("acme", 5)}}
	put := &fakePutter{}
	e := newExporter(store, src, put, "acme")
	e.Batch = 2
	e.Tick(ctx)
	src.seen = nil
	src.fakeSource["acme"] = chain("acme", 8)
	e.Tick(ctx)
	if fmt.Sprint(src.seen) != "[4 5 6 7 5 6 7]" {
		t.Fatalf("second tick read %v, want only the records after the cursor", src.seen)
	}
	st, _, _ := store.State(ctx, "acme", s.ID)
	if st.Exported != 8 || st.Total != 8 || st.DeliveredPrefix != 7 {
		t.Fatalf("state = %+v", st)
	}
	if got := seqs(t, put.objects["acme-audit/"+ObjectKey(s, 5, 6)]); fmt.Sprint(got) != "[5 6]" {
		t.Fatalf("last batch seqs = %v", got)
	}
}

func TestStoppedPositionedReadStillCountsTheHead(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	if _, err := store.PutSink(ctx, s); err != nil {
		t.Fatal(err)
	}
	envs := chain("acme", 100)
	envs[1].Payload = []byte(strings.Repeat("x", 600*1024))
	e := newExporter(store, &positionedSource{fakeSource: fakeSource{"acme": envs}}, &fakePutter{}, "acme")
	e.Tick(ctx)
	st, _, _ := store.State(ctx, "acme", s.ID)
	if st.Exported != 1 || st.Total != 100 {
		t.Fatalf("exported %d, total %d; want 1 of 100", st.Exported, st.Total)
	}
}

func TestExternalIDIsMintedPerSinkAndNeverChanges(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	s.ExternalID = "caller-chosen"
	first, err := store.PutSink(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.ExternalID) != 32 || first.ExternalID == "caller-chosen" {
		t.Fatalf("external id = %q, want 32 hex chars minted by the gateway", first.ExternalID)
	}
	s.Bucket = "acme-audit-2"
	again, err := store.PutSink(ctx, s)
	if err != nil || again.ExternalID != first.ExternalID || again.Bucket != "acme-audit-2" {
		t.Fatalf("update changed the external id: %q -> %q (%v)", first.ExternalID, again.ExternalID, err)
	}
	other, _ := store.PutSink(ctx, sink("acme", "s3-dr"))
	globex, _ := store.PutSink(ctx, sink("globex", "s3-main"))
	if other.ExternalID == first.ExternalID || globex.ExternalID == first.ExternalID {
		t.Fatal("two sinks share an external id")
	}
	got, _ := store.Sinks(ctx, "acme")
	for _, g := range got {
		if g.ID == "s3-main" && g.ExternalID != first.ExternalID {
			t.Fatalf("stored external id %q, returned %q", g.ExternalID, first.ExternalID)
		}
	}
}

type fakeSTS struct{ got *sts.AssumeRoleInput }

func (f *fakeSTS) AssumeRole(_ context.Context, in *sts.AssumeRoleInput, _ ...func(*sts.Options)) (*sts.AssumeRoleOutput, error) {
	f.got = in
	return &sts.AssumeRoleOutput{Credentials: &ststypes.Credentials{
		AccessKeyId: aws.String("AKIA"), SecretAccessKey: aws.String("s"), SessionToken: aws.String("t"),
		Expiration: aws.Time(time.Now().Add(time.Hour)),
	}}, nil
}

type fakeS3 struct {
	creds aws.CredentialsProvider
	got   *s3.PutObjectInput
}

func (f *fakeS3) PutObject(ctx context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if _, err := f.creds.Retrieve(ctx); err != nil {
		return nil, err
	}
	f.got = in
	return &s3.PutObjectOutput{}, nil
}

func TestAWSPutterAssumesTheCustomerRoleWithTheExternalID(t *testing.T) {
	st, s3c := &fakeSTS{}, &fakeS3{}
	var region string
	p := &AWSPutter{STS: st, NewS3: func(r string, c aws.CredentialsProvider) S3PutAPI {
		region, s3c.creds = r, c
		return s3c
	}}
	s := sink("acme", "s3-main")
	if err := p.Put(context.Background(), s, "k", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if aws.ToString(st.got.RoleArn) != s.RoleARN || aws.ToString(st.got.ExternalId) != "ext-acme" ||
		aws.ToString(st.got.RoleSessionName) != "audit-export-acme" {
		t.Fatalf("assume role input: %+v", st.got)
	}
	if region != "us-east-1" || aws.ToString(s3c.got.Bucket) != "acme-audit" ||
		aws.ToString(s3c.got.ExpectedBucketOwner) != "123456789012" {
		t.Fatalf("put input: region %s %+v", region, s3c.got)
	}
}
