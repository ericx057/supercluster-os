package residency

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func kringFixture(t *testing.T, p ResidencyPolicy) (*KeyRing, *FakeSink, time.Time, string) {
	t.Helper()
	ts := time.Date(2026, 5, 28, 23, 30, 0, 0, time.UTC)
	id := "key-evt-0001"
	store := seededStore(t, p)
	sink := NewFakeSink()
	kr, err := NewKeyRing(store, sink,
		WithKeyRingClock(fixedClock(ts)),
		WithKeyRingIDFunc(fixedID(id)),
	)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	return kr, sink, ts, id
}

func optInPolicy() ResidencyPolicy {
	p := testPolicy()
	p.ReplicationOptIn = true
	return p
}

func TestNewKeyRing_NilStore(t *testing.T) {
	_, err := NewKeyRing(nil, NewFakeSink())
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKeyRing_NilSink(t *testing.T) {
	_, err := NewKeyRing(NewInMemoryStore(), nil)
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKeyRing_NilClock(t *testing.T) {
	_, err := NewKeyRing(NewInMemoryStore(), NewFakeSink(), WithKeyRingClock(nil))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKeyRing_NilIDFunc(t *testing.T) {
	_, err := NewKeyRing(NewInMemoryStore(), NewFakeSink(), WithKeyRingIDFunc(nil))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKeyRing_HappyPath(t *testing.T) {
	kr, err := NewKeyRing(NewInMemoryStore(), NewFakeSink())
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	if kr == nil {
		t.Fatal("nil keyring")
	}
	if kr.clock == nil || kr.newEventID == nil {
		t.Fatal("default clock/newEventID unset")
	}
}

func TestKeyRing_BindKey_HappyPath(t *testing.T) {
	kr, sink, _, _ := kringFixture(t, testPolicy())
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatalf("bind: %v", err)
	}
	loc, err := kr.Locator(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("locator: %v", err)
	}
	if loc.Tenant != "tenant-a" || loc.PrimaryRegion != "us-east-1" || loc.KeyID != "cmk-abc" {
		t.Fatalf("locator: %+v", loc)
	}
	if len(loc.Replicas) != 0 {
		t.Fatalf("fresh bind must have no replicas: %+v", loc.Replicas)
	}
	if reps := sink.Replications(); len(reps) != 0 {
		t.Fatalf("BindKey must not emit KeyReplicatedEvent: %v", reps)
	}
}

func TestKeyRing_BindKey_RejectsEmptyInputs(t *testing.T) {
	kr, _, _, _ := kringFixture(t, testPolicy())
	cases := []struct {
		name   string
		tenant string
		region Region
		keyID  string
	}{
		{"empty-tenant", "", "us-east-1", "k"},
		{"empty-region", "tenant-a", "", "k"},
		{"empty-keyID", "tenant-a", "us-east-1", ""},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			err := kr.BindKey(context.Background(), c.tenant, c.region, c.keyID)
			requireCoreCode(t, err, core.INVALID_QUERY)
		})
	}
}

func TestKeyRing_BindKey_RejectsRegionMismatch(t *testing.T) {
	kr, _, _, _ := kringFixture(t, testPolicy())
	err := kr.BindKey(context.Background(), "tenant-a", "us-west-2", "cmk-abc")
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
}

func TestKeyRing_BindKey_RejectsMissingPolicy(t *testing.T) {
	kr := mustKeyRing(t, NewInMemoryStore(), NewFakeSink())
	err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKeyRing_BindKey_CancelledContext(t *testing.T) {
	kr, _, _, _ := kringFixture(t, testPolicy())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc")
	requireCoreCode(t, err, core.CONTEXT_CANCELED)
}

func TestKeyRing_BindKey_Idempotent(t *testing.T) {
	kr, _, _, _ := kringFixture(t, testPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatalf("idempotent re-bind: %v", err)
	}
}

func TestKeyRing_BindKey_RotateRejected(t *testing.T) {
	kr, _, _, _ := kringFixture(t, testPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-old"); err != nil {
		t.Fatal(err)
	}
	err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-new")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_RegisterReplica_HappyPath(t *testing.T) {
	kr, sink, ts, id := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatalf("replica: %v", err)
	}
	loc, err := kr.Locator(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("locator: %v", err)
	}
	if len(loc.Replicas) != 1 || loc.Replicas[0] != Region("us-west-2") {
		t.Fatalf("replicas: %+v", loc.Replicas)
	}
	evs := sink.Replications()
	if len(evs) != 1 {
		t.Fatalf("expected 1 KeyReplicatedEvent, got %d", len(evs))
	}
	ev := evs[0]
	if ev.EventID != id {
		t.Fatalf("event id: want %q got %q", id, ev.EventID)
	}
	if !ev.Timestamp.Equal(ts) {
		t.Fatalf("event ts: want %v got %v", ts, ev.Timestamp)
	}
	if ev.TenantID != "tenant-a" || ev.KeyID != "cmk-abc" ||
		ev.SourceRegion != "us-east-1" || ev.TargetRegion != "us-west-2" {
		t.Fatalf("event payload: %+v", ev)
	}
}

func TestKeyRing_RegisterReplica_RequiresOptIn(t *testing.T) {
	kr, sink, _, _ := kringFixture(t, testPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2")
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
	loc, _ := kr.Locator(ctx, "tenant-a")
	if len(loc.Replicas) != 0 {
		t.Fatalf("opt-in refused must not record replica: %+v", loc.Replicas)
	}
	if reps := sink.Replications(); len(reps) != 0 {
		t.Fatalf("refused replica must not emit KeyReplicatedEvent: %v", reps)
	}
	decs := sink.Decisions()
	if len(decs) != 1 {
		t.Fatalf("expected 1 ResidencyDecisionEvent, got %d", len(decs))
	}
	if decs[0].Kind != ViolationKeyReplication.String() {
		t.Fatalf("decision kind: %q", decs[0].Kind)
	}
	if decs[0].Allowed {
		t.Fatalf("refused replica audit event must be Allowed=false")
	}
}

func TestKeyRing_RegisterReplica_RejectsRegionOutsideAllowed(t *testing.T) {
	kr, sink, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err := kr.RegisterReplica(ctx, "tenant-a", "ap-south-1")
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
	if reps := sink.Replications(); len(reps) != 0 {
		t.Fatalf("refused replica must not emit success event: %v", reps)
	}
	decs := sink.Decisions()
	if len(decs) != 1 || decs[0].Kind != ViolationKeyReplication.String() {
		t.Fatalf("expected 1 KeyReplication deny event, got %v", decs)
	}
}

func TestKeyRing_RegisterReplica_RejectsPrimaryRegion(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err := kr.RegisterReplica(ctx, "tenant-a", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_RegisterReplica_RequiresPriorBind(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	err := kr.RegisterReplica(context.Background(), "tenant-a", "us-west-2")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_RegisterReplica_Idempotent(t *testing.T) {
	kr, sink, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatal(err)
	}
	if err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatalf("idempotent: %v", err)
	}
	if got := len(sink.Replications()); got != 1 {
		t.Fatalf("idempotent replica emitted %d events, want 1", got)
	}
}

func TestKeyRing_RegisterReplica_InvalidInputs(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		tenant string
		region Region
	}{
		{"empty-tenant", "", "us-west-2"},
		{"empty-region", "tenant-a", ""},
		{"bad-region", "tenant-a", "US WEST 2"},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			err := kr.RegisterReplica(ctx, c.tenant, c.region)
			requireCoreCode(t, err, core.INVALID_QUERY)
		})
	}
}

func TestKeyRing_RegisterReplica_CancelledCtx(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx, cancel := context.WithCancel(context.Background())
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	cancel()
	err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2")
	requireCoreCode(t, err, core.CONTEXT_CANCELED)
}

func TestKeyRing_ReplicateAll_HappyPath(t *testing.T) {
	p := optInPolicy()
	p.AllowedRegions = []Region{"us-east-1", "us-west-2", "eu-west-1"}
	kr, sink, _, _ := kringFixture(t, p)
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.ReplicateAll(ctx, "tenant-a"); err != nil {
		t.Fatalf("replicate-all: %v", err)
	}
	loc, _ := kr.Locator(ctx, "tenant-a")
	if len(loc.Replicas) != 2 {
		t.Fatalf("replicas: %+v", loc.Replicas)
	}
	if got := len(sink.Replications()); got != 2 {
		t.Fatalf("expected 2 replication events, got %d", got)
	}
}

func TestKeyRing_ReplicateAll_RequiresOptIn(t *testing.T) {
	kr, _, _, _ := kringFixture(t, testPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err := kr.ReplicateAll(ctx, "tenant-a")
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
}

func TestKeyRing_ReplicateAll_RequiresPriorBind(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	err := kr.ReplicateAll(context.Background(), "tenant-a")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_ReplicateAll_Idempotent(t *testing.T) {
	p := optInPolicy()
	p.AllowedRegions = []Region{"us-east-1", "us-west-2"}
	kr, sink, _, _ := kringFixture(t, p)
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.ReplicateAll(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := kr.ReplicateAll(ctx, "tenant-a"); err != nil {
		t.Fatalf("idempotent ReplicateAll: %v", err)
	}
	if got := len(sink.Replications()); got != 1 {
		t.Fatalf("idempotent ReplicateAll emitted %d events, want 1", got)
	}
}

func TestKeyRing_ResolveRegion_PrimaryAndReplica(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatal(err)
	}
	id, err := kr.ResolveRegion(ctx, "tenant-a", "us-east-1")
	if err != nil || id != "cmk-abc" {
		t.Fatalf("primary resolve: id=%q err=%v", id, err)
	}
	id, err = kr.ResolveRegion(ctx, "tenant-a", "us-west-2")
	if err != nil || id != "cmk-abc" {
		t.Fatalf("replica resolve: id=%q err=%v", id, err)
	}
}

func TestKeyRing_ResolveRegion_Unknown(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	_, err := kr.ResolveRegion(ctx, "tenant-a", "ap-south-1")
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
}

func TestKeyRing_ResolveRegion_UnknownTenant(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	_, err := kr.ResolveRegion(context.Background(), "tenant-z", "us-east-1")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKeyRing_ResolveRegion_InvalidInputs(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	_, err := kr.ResolveRegion(ctx, "", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
	_, err = kr.ResolveRegion(ctx, "tenant-a", "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_ResolveRegion_CancelledCtx(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := kr.ResolveRegion(ctx, "tenant-a", "us-east-1")
	requireCoreCode(t, err, core.CONTEXT_CANCELED)
}

func TestKeyRing_Unbind(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatal(err)
	}
	if err := kr.Unbind(ctx, "tenant-a"); err != nil {
		t.Fatalf("unbind: %v", err)
	}
	_, err := kr.Locator(ctx, "tenant-a")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKeyRing_Unbind_Idempotent(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	if err := kr.Unbind(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("unbind absent: %v", err)
	}
}

func TestKeyRing_Unbind_EmptyTenant(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	err := kr.Unbind(context.Background(), "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_Locator_DefensiveCopy(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	if err := kr.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatal(err)
	}
	loc, _ := kr.Locator(ctx, "tenant-a")
	loc.Replicas[0] = "tampered"
	loc2, _ := kr.Locator(ctx, "tenant-a")
	if loc2.Replicas[0] != Region("us-west-2") {
		t.Fatalf("Locator did not return defensive copy: %+v", loc2.Replicas)
	}
}

func TestKeyRing_Locator_UnknownTenant(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	_, err := kr.Locator(context.Background(), "tenant-z")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKeyRing_RegisterReplica_SinkFailure(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatal(err)
	}
	sinkErr := errors.New("sink down")
	sink := &flakyKeySink{
		decisions:   func(_ ResidencyDecisionEvent) error { return nil },
		replication: func(_ KeyReplicatedEvent) error { return sinkErr },
	}
	kr, err := NewKeyRing(store, sink)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err = kr.RegisterReplica(ctx, "tenant-a", "us-west-2")
	if !errors.Is(err, sinkErr) {
		t.Fatalf("expected sink error, got %v", err)
	}
	loc, _ := kr.Locator(ctx, "tenant-a")
	if len(loc.Replicas) != 0 {
		t.Fatalf("sink failure must not record replica: %+v", loc.Replicas)
	}
}

type flakyKeySink struct {
	mu          sync.Mutex
	decisions   func(ResidencyDecisionEvent) error
	replication func(KeyReplicatedEvent) error
}

func (s *flakyKeySink) OnDecision(_ context.Context, ev ResidencyDecisionEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decisions(ev)
}

func (s *flakyKeySink) OnKeyReplicated(_ context.Context, ev KeyReplicatedEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replication(ev)
}

func TestKeyRing_Concurrent_BindAndReplicate(t *testing.T) {
	p := optInPolicy()
	p.AllowedRegions = []Region{"us-east-1", "us-west-2", "eu-west-1", "ap-northeast-1"}
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	const n = 32
	targets := []Region{"us-west-2", "eu-west-1", "ap-northeast-1"}
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			region := targets[i%len(targets)]
			if err := kr.RegisterReplica(context.Background(), "tenant-a", region); err != nil {
				t.Errorf("call %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	loc, _ := kr.Locator(context.Background(), "tenant-a")
	if len(loc.Replicas) != len(targets) {
		t.Fatalf("expected %d unique replicas, got %d: %+v",
			len(targets), len(loc.Replicas), loc.Replicas)
	}
}

func TestKeyRing_ReplicateAll_EmptyTenant(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	err := kr.ReplicateAll(context.Background(), "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_ReplicateAll_CancelledCtx(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := kr.ReplicateAll(ctx, "tenant-a")
	requireCoreCode(t, err, core.CONTEXT_CANCELED)
}

func TestKeyRing_ReplicateAll_MissingPolicy(t *testing.T) {
	kr := mustKeyRing(t, NewInMemoryStore(), NewFakeSink())
	err := kr.ReplicateAll(context.Background(), "tenant-a")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKeyRing_Locator_EmptyTenant(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	_, err := kr.Locator(context.Background(), "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_Locator_CancelledCtx(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := kr.Locator(ctx, "tenant-a")
	requireCoreCode(t, err, core.CONTEXT_CANCELED)
}

func TestKeyRing_Unbind_CancelledCtx(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := kr.Unbind(ctx, "tenant-a")
	requireCoreCode(t, err, core.CONTEXT_CANCELED)
}

func TestKeyRing_RegisterReplica_InvalidRegionSpaces(t *testing.T) {
	kr, _, _, _ := kringFixture(t, optInPolicy())
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err := kr.RegisterReplica(context.Background(), "tenant-a", Region("bad region"))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestKeyRing_RegisterReplica_MissingPolicy(t *testing.T) {
	kr := mustKeyRing(t, NewInMemoryStore(), NewFakeSink())
	err := kr.RegisterReplica(context.Background(), "tenant-a", "us-west-2")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKeyRing_RegisterReplica_DenyAndSinkFailure(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatal(err)
	}
	sinkErr := errors.New("decision sink down")
	sink := &flakyKeySink{
		decisions:   func(_ ResidencyDecisionEvent) error { return sinkErr },
		replication: func(_ KeyReplicatedEvent) error { return nil },
	}
	kr, err := NewKeyRing(store, sink)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := kr.BindKey(ctx, "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	err = kr.RegisterReplica(ctx, "tenant-a", "ap-south-1")
	if !errors.Is(err, sinkErr) {
		t.Fatalf("expected sink error joined, got %v", err)
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Fatalf("expected RESIDENCY_VIOLATION in chain, got %v", err)
	}
}

func mustKeyRing(t *testing.T, store PolicyStore, sink Sink) *KeyRing {
	t.Helper()
	kr, err := NewKeyRing(store, sink)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	return kr
}

var _ keyRingSurface = (*KeyRing)(nil)

type keyRingSurface interface {
	BindKey(ctx context.Context, tenant string, region Region, keyID string) error
	RegisterReplica(ctx context.Context, tenant string, region Region) error
	ReplicateAll(ctx context.Context, tenant string) error
	ResolveRegion(ctx context.Context, tenant string, region Region) (string, error)
	Locator(ctx context.Context, tenant string) (KeyLocator, error)
	Unbind(ctx context.Context, tenant string) error
}
