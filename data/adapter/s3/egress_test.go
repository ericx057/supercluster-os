package s3_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

func TestAllEgressOps_StableOrder(t *testing.T) {
	t.Parallel()
	first := s3pkg.AllEgressOps()
	for i := 0; i < 99; i++ {
		got := s3pkg.AllEgressOps()
		if len(got) != len(first) {
			t.Fatalf("call %d: len = %d, want %d", i+2, len(got), len(first))
		}
		for j, op := range got {
			if op != first[j] {
				t.Fatalf("call %d: op[%d] = %q, want %q", i+2, j, op, first[j])
			}
		}
	}
}

func TestAllEgressOps_AllPresent(t *testing.T) {
	t.Parallel()
	want := []s3pkg.EgressOp{
		s3pkg.EgressOpGet,
		s3pkg.EgressOpList,
		s3pkg.EgressOpHead,
		s3pkg.EgressOpPut,
		s3pkg.EgressOpDelete,
		s3pkg.EgressOpCopy,
		s3pkg.EgressOpStream,
	}
	got := s3pkg.AllEgressOps()
	if len(got) != len(want) {
		t.Fatalf("AllEgressOps() returned %d ops, want %d; got %v", len(got), len(want), got)
	}
	seen := make(map[s3pkg.EgressOp]bool, len(want))
	for _, op := range got {
		seen[op] = true
	}
	for _, op := range want {
		if !seen[op] {
			t.Errorf("op %q missing from AllEgressOps()", op)
		}
	}
}

func egressBuildAdapter(t *testing.T, obs base.Observer) *s3pkg.S3Adapter {
	t.Helper()
	d := newCountingDriver()
	if obs == nil {
		obs = noopObserver{}
	}
	a, err := s3pkg.NewS3Adapter(d, obs, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	return a
}

func egressBuildConnectedAdapter(t *testing.T, obs base.Observer, tenant, sourceID string) *s3pkg.S3Adapter {
	t.Helper()
	a := egressBuildAdapter(t, obs)
	cfg := core.ConnectionConfig{
		Tenant:   tenant,
		SourceID: sourceID,
		Options: map[string]string{
			"region":           "us-east-1",
			"buckets":          "test-bucket",
			"allowed_prefixes": "data/",
		},
	}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = conn
	return a
}

func TestRecordEgress_PositiveBytes_RecordedOnFamilyBase(t *testing.T) {
	t.Parallel()
	a := egressBuildConnectedAdapter(t, nil, "tenant-1", "src-1")

	a.RecordEgress(s3pkg.EgressOpGet, 1024)

	snap := a.Egress().Snapshot()
	key := "tenant-1|src-1"
	got, ok := snap[key]
	if !ok {
		t.Fatalf("key %q not found in snapshot; snapshot = %v", key, snap)
	}
	if got != 1024 {
		t.Fatalf("snapshot[%q] = %d, want 1024", key, got)
	}
}

func TestRecordEgress_ZeroBytes_NoOp(t *testing.T) {
	t.Parallel()
	a := egressBuildConnectedAdapter(t, nil, "tenant-z", "src-z")

	a.RecordEgress(s3pkg.EgressOpPut, 0)

	snap := a.Egress().Snapshot()
	key := "tenant-z|src-z"
	if v, ok := snap[key]; ok {
		t.Fatalf("zero-byte record must not appear in snapshot; got key %q = %d", key, v)
	}
}

func TestRecordEgress_NegativeBytes_NoOp(t *testing.T) {
	t.Parallel()
	a := egressBuildConnectedAdapter(t, nil, "tenant-n", "src-n")

	a.RecordEgress(s3pkg.EgressOpDelete, -1)

	snap := a.Egress().Snapshot()
	key := "tenant-n|src-n"
	if v, ok := snap[key]; ok {
		t.Fatalf("negative-byte record must not appear in snapshot; got key %q = %d", key, v)
	}
}

func TestRecordEgress_RaceClean_100Goroutines(t *testing.T) {
	t.Parallel()
	a := egressBuildConnectedAdapter(t, nil, "tenant-r", "src-r")

	const goroutines = 100
	const bytesEach = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			a.RecordEgress(s3pkg.EgressOpStream, bytesEach)
		}()
	}
	wg.Wait()

	snap := a.Egress().Snapshot()
	key := "tenant-r|src-r"
	got, ok := snap[key]
	if !ok {
		t.Fatalf("key %q not found after 100 goroutines", key)
	}
	const want = int64(goroutines * bytesEach)
	if got != want {
		t.Fatalf("snapshot[%q] = %d, want %d", key, got, want)
	}
}

func TestRecordEgress_PreConnect_NoTenantSource_StillSafe(t *testing.T) {
	t.Parallel()
	a := egressBuildAdapter(t, nil)

	a.RecordEgress(s3pkg.EgressOpHead, 256)

	snap := a.Egress().Snapshot()
	key := "|"
	got, ok := snap[key]
	if !ok {
		t.Fatalf("pre-Connect recording must appear under %q; snapshot = %v", key, snap)
	}
	if got != 256 {
		t.Fatalf("snapshot[%q] = %d, want 256", key, got)
	}
}

func TestS3Adapter_Connect_PopulatesTenantSource(t *testing.T) {
	t.Parallel()
	a := egressBuildAdapter(t, nil)

	cfg := core.ConnectionConfig{
		Tenant:   "acme",
		SourceID: "warehouse-prod",
		Options: map[string]string{
			"region":           "us-west-2",
			"buckets":          "acme-bucket",
			"allowed_prefixes": "logs/",
		},
	}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = conn

	a.RecordEgress(s3pkg.EgressOpList, 512)
	snap := a.Egress().Snapshot()
	key := "acme|warehouse-prod"
	got, ok := snap[key]
	if !ok {
		t.Fatalf("Connect must populate tenant+source; key %q not found; snapshot = %v", key, snap)
	}
	if got != 512 {
		t.Fatalf("snapshot[%q] = %d, want 512", key, got)
	}
}

type capturingObserver struct {
	mu     sync.Mutex
	events []capturedEvent
}

type capturedEvent struct {
	level   base.LogLevel
	message string
	fields  map[string]string
}

func (o *capturingObserver) Log(_ context.Context, level base.LogLevel, msg string, fields map[string]string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := make(map[string]string, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	o.events = append(o.events, capturedEvent{level: level, message: msg, fields: cp})
}

func (o *capturingObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (o *capturingObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

func (o *capturingObserver) Events() []capturedEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := make([]capturedEvent, len(o.events))
	copy(cp, o.events)
	return cp
}

func TestRecordEgress_ObserverEmitsStructuredEvent(t *testing.T) {
	t.Parallel()
	obs := &capturingObserver{}
	a := egressBuildConnectedAdapter(t, obs, "obs-tenant", "obs-src")

	a.Egress().AttachObserver(obs)

	a.RecordEgress(s3pkg.EgressOpPut, 512)

	events := obs.Events()
	var egressEvents []capturedEvent
	for _, ev := range events {
		if ev.message == "data_egress" {
			egressEvents = append(egressEvents, ev)
		}
	}
	if len(egressEvents) == 0 {
		t.Fatalf("expected at least one data_egress event, got none; all events = %v", events)
	}
	ev := egressEvents[len(egressEvents)-1]

	if ev.fields["bytes"] != "512" {
		t.Errorf("event bytes = %q, want %q", ev.fields["bytes"], "512")
	}
	if ev.fields["tenant"] != "obs-tenant" {
		t.Errorf("event tenant = %q, want %q", ev.fields["tenant"], "obs-tenant")
	}
	if ev.fields["source"] != "obs-src" {
		t.Errorf("event source = %q, want %q", ev.fields["source"], "obs-src")
	}
	forbidden := []string{"bucket", "key", "secret", "arn", "kms"}
	for _, f := range forbidden {
		if _, ok := ev.fields[f]; ok {
			t.Errorf("forbidden field %q found in observer event: %v", f, ev.fields)
		}
	}
	if ev.level != base.LogLevelInfo {
		t.Errorf("event level = %v, want LogLevelInfo", ev.level)
	}
	if ev.message != "data_egress" {
		t.Errorf("event message = %q, want %q", ev.message, "data_egress")
	}

	_ = fmt.Sprintf
}
