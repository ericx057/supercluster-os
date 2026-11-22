package residency

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func fixedClock(t time.Time) func() time.Time { return func() time.Time { return t } }

func fixedID(id string) func() string { return func() string { return id } }

func counterID() func() string {
	var n uint64
	return func() string {
		v := atomic.AddUint64(&n, 1)
		return "id-" + formatUint(v)
	}
}

func formatUint(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

type erroringSink struct{ err error }

func (s *erroringSink) OnDecision(_ context.Context, _ ResidencyDecisionEvent) error {
	return s.err
}

func (s *erroringSink) OnKeyReplicated(_ context.Context, _ KeyReplicatedEvent) error {
	return s.err
}

type erroringStore struct{ err error }

func (s *erroringStore) Put(_ context.Context, _ ResidencyPolicy) error { return nil }
func (s *erroringStore) Get(_ context.Context, _ string) (ResidencyPolicy, error) {
	return ResidencyPolicy{}, s.err
}
func (s *erroringStore) Delete(_ context.Context, _ string) error { return nil }
func (s *erroringStore) Tenants(_ context.Context) []string       { return []string{} }

func seededStore(t *testing.T, p ResidencyPolicy) PolicyStore {
	t.Helper()
	s := NewInMemoryStore()
	if err := s.Put(context.Background(), p); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return s
}

func testPolicy() ResidencyPolicy {
	return ResidencyPolicy{
		Tenant:             "tenant-a",
		Primary:            "us-east-1",
		AllowedRegions:     []Region{"us-east-1", "us-west-2"},
		AuditExportRegions: []Region{"eu-central-1"},
		ReplicationOptIn:   false,
	}
}

func newTestEnforcer(t *testing.T) (*DefaultEnforcer, *FakeSink, time.Time, string) {
	t.Helper()
	ts := time.Date(2026, 5, 28, 23, 0, 0, 0, time.UTC)
	id := "evt-0001"
	sink := NewFakeSink()
	enf, err := NewDefaultEnforcer(
		seededStore(t, testPolicy()),
		sink,
		WithEnforcerClock(fixedClock(ts)),
		WithEnforcerIDFunc(fixedID(id)),
	)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	return enf, sink, ts, id
}

func requireCoreCode(t *testing.T, err error, code core.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *core.Error{%s}, got nil", code)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T (%v)", err, err)
	}
	if ce.Code != code {
		t.Fatalf("expected code %s, got %s", code, ce.Code)
	}
}

func TestNewDefaultEnforcer_NilStore(t *testing.T) {
	_, err := NewDefaultEnforcer(nil, NewFakeSink())
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewDefaultEnforcer_NilSink(t *testing.T) {
	_, err := NewDefaultEnforcer(NewInMemoryStore(), nil)
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewDefaultEnforcer_NilClockOption(t *testing.T) {
	_, err := NewDefaultEnforcer(NewInMemoryStore(), NewFakeSink(),
		WithEnforcerClock(nil))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewDefaultEnforcer_NilIDFuncOption(t *testing.T) {
	_, err := NewDefaultEnforcer(NewInMemoryStore(), NewFakeSink(),
		WithEnforcerIDFunc(nil))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewDefaultEnforcer_HappyPath(t *testing.T) {
	enf, err := NewDefaultEnforcer(NewInMemoryStore(), NewFakeSink())
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	if enf == nil {
		t.Fatal("nil enforcer")
	}
	if enf.clock == nil {
		t.Fatal("default clock unset")
	}
	if enf.newEventID == nil {
		t.Fatal("default newEventID unset")
	}
	first := enf.newEventID()
	second := enf.newEventID()
	if first == "" || second == "" {
		t.Fatal("default newEventID returned empty")
	}
	if first == second {
		t.Fatalf("default newEventID collided: %q == %q", first, second)
	}
	if delta := time.Since(enf.clock()); delta < 0 || delta > 5*time.Second {
		t.Fatalf("default clock too far from now: %v", delta)
	}
}

func TestDefaultEnforcer_InterfaceAssertion(t *testing.T) {
	var _ Enforcer = (*DefaultEnforcer)(nil)
}

type methodCall struct {
	name   string
	kind   ViolationKind
	denyMs string
	fn     func(*DefaultEnforcer, context.Context, string, Region) (Decision, error)
}

func allMethods() []methodCall {
	return []methodCall{
		{
			name:   "Registration",
			kind:   ViolationRegistration,
			denyMs: "residency: source region not in allowed_regions",
			fn: func(e *DefaultEnforcer, ctx context.Context, t string, r Region) (Decision, error) {
				return e.CheckRegistration(ctx, t, r)
			},
		},
		{
			name:   "Connect",
			kind:   ViolationConnect,
			denyMs: "residency: connect target region not in allowed_regions",
			fn: func(e *DefaultEnforcer, ctx context.Context, t string, r Region) (Decision, error) {
				return e.CheckConnect(ctx, t, r)
			},
		},
		{
			name:   "AuditExport",
			kind:   ViolationAuditExport,
			denyMs: "residency: audit export region not allowed",
			fn: func(e *DefaultEnforcer, ctx context.Context, t string, r Region) (Decision, error) {
				return e.CheckAuditExport(ctx, t, r)
			},
		},
		{
			name:   "Request",
			kind:   ViolationRequest,
			denyMs: "residency: request region not in allowed_regions",
			fn: func(e *DefaultEnforcer, ctx context.Context, t string, r Region) (Decision, error) {
				return e.CheckRequest(ctx, t, r)
			},
		},
	}
}

func TestEnforcer_AllowPath(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			enf, sink, ts, id := newTestEnforcer(t)
			dec, err := m.fn(enf, context.Background(), "tenant-a", Region("us-east-1"))
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if !dec.Allowed {
				t.Fatalf("expected allow, got %+v", dec)
			}
			if dec.Kind != ViolationUnspecified {
				t.Fatalf("allow kind should be Unspecified, got %v", dec.Kind)
			}
			if dec.Tenant != "tenant-a" || dec.Region != "us-east-1" {
				t.Fatalf("decision identity wrong: %+v", dec)
			}
			if !dec.Hint.IsZero() {
				t.Fatalf("allow path must not carry a hint: %+v", dec.Hint)
			}
			evs := sink.Decisions()
			if len(evs) != 1 {
				t.Fatalf("expected 1 event, got %d", len(evs))
			}
			ev := evs[0]
			if ev.EventID != id {
				t.Fatalf("event id: want %q got %q", id, ev.EventID)
			}
			if !ev.Timestamp.Equal(ts) {
				t.Fatalf("event ts: want %v got %v", ts, ev.Timestamp)
			}
			if ev.Kind != "ALLOWED" {
				t.Fatalf("event kind: want ALLOWED got %q", ev.Kind)
			}
			if ev.Region != "us-east-1" {
				t.Fatalf("event region: want us-east-1 got %q", ev.Region)
			}
			if ev.RedirectRegion != "" {
				t.Fatalf("allow event must not carry RedirectRegion: %q", ev.RedirectRegion)
			}
		})
	}
}

func TestEnforcer_DenyPath(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			enf, sink, ts, id := newTestEnforcer(t)
			region := Region("ap-south-1")
			dec, err := m.fn(enf, context.Background(), "tenant-a", region)
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if dec.Allowed {
				t.Fatalf("expected deny, got %+v", dec)
			}
			if dec.Kind != m.kind {
				t.Fatalf("kind: want %v got %v", m.kind, dec.Kind)
			}
			if dec.Reason != m.denyMs {
				t.Fatalf("reason: want %q got %q", m.denyMs, dec.Reason)
			}
			if dec.Hint.Region != Region("us-east-1") {
				t.Fatalf("hint region: want us-east-1 got %q", dec.Hint.Region)
			}
			evs := sink.Decisions()
			if len(evs) != 1 {
				t.Fatalf("expected 1 event, got %d", len(evs))
			}
			ev := evs[0]
			if ev.EventID != id {
				t.Fatalf("event id: want %q got %q", id, ev.EventID)
			}
			if !ev.Timestamp.Equal(ts) {
				t.Fatalf("event ts: want %v got %v", ts, ev.Timestamp)
			}
			if ev.Kind != m.kind.String() {
				t.Fatalf("event kind: want %q got %q", m.kind.String(), ev.Kind)
			}
			if ev.RedirectRegion != "us-east-1" {
				t.Fatalf("event redirect: want us-east-1 got %q", ev.RedirectRegion)
			}
		})
	}
}

func TestEnforcer_EmptyTenant(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			enf, sink, _, _ := newTestEnforcer(t)
			dec, err := m.fn(enf, context.Background(), "", Region("us-east-1"))
			requireCoreCode(t, err, core.INVALID_QUERY)
			if dec.Allowed {
				t.Fatalf("must not allow on invalid input: %+v", dec)
			}
			if len(sink.Decisions()) != 0 {
				t.Fatalf("invalid input must not emit audit event")
			}
		})
	}
}

func TestEnforcer_InvalidRegion(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			enf, sink, _, _ := newTestEnforcer(t)
			dec, err := m.fn(enf, context.Background(), "tenant-a", Region(""))
			requireCoreCode(t, err, core.INVALID_QUERY)
			if dec.Allowed {
				t.Fatalf("must not allow on invalid input: %+v", dec)
			}
			if len(sink.Decisions()) != 0 {
				t.Fatalf("invalid input must not emit audit event")
			}
		})
	}
}

func TestEnforcer_CancelledContext(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			enf, _, _, _ := newTestEnforcer(t)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			dec, err := m.fn(enf, ctx, "tenant-a", Region("us-east-1"))
			requireCoreCode(t, err, core.CONTEXT_CANCELED)
			if dec.Allowed {
				t.Fatalf("cancelled ctx must not allow: %+v", dec)
			}
		})
	}
}

func TestEnforcer_MissingPolicy_FailsClosed(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			ts := time.Date(2026, 5, 28, 23, 0, 0, 0, time.UTC)
			id := "evt-missing"
			sink := NewFakeSink()
			enf, err := NewDefaultEnforcer(
				NewInMemoryStore(),
				sink,
				WithEnforcerClock(fixedClock(ts)),
				WithEnforcerIDFunc(fixedID(id)),
			)
			if err != nil {
				t.Fatalf("ctor: %v", err)
			}
			dec, runErr := m.fn(enf, context.Background(), "tenant-a", Region("us-east-1"))
			if runErr != nil {
				t.Fatalf("missing policy must be Decision-level deny, not infra error: %v", runErr)
			}
			if dec.Allowed {
				t.Fatalf("missing policy must fail closed: %+v", dec)
			}
			if dec.Reason != "residency: no policy registered for tenant" {
				t.Fatalf("reason: %q", dec.Reason)
			}
			if !dec.Hint.IsZero() {
				t.Fatalf("hint should be zero when no policy known: %+v", dec.Hint)
			}
			evs := sink.Decisions()
			if len(evs) != 1 {
				t.Fatalf("expected 1 audit event, got %d", len(evs))
			}
			if evs[0].Kind != "UNKNOWN" && evs[0].Kind != "VIOLATION_UNSPECIFIED" {
				t.Fatalf("missing-policy event kind: %q", evs[0].Kind)
			}
		})
	}
}

func TestEnforcer_StoreFailure(t *testing.T) {
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			storeErr := core.New(core.INTERNAL_ERROR, "store boom")
			ts := time.Date(2026, 5, 28, 23, 0, 0, 0, time.UTC)
			id := "evt-store-boom"
			sink := NewFakeSink()
			enf, err := NewDefaultEnforcer(
				&erroringStore{err: storeErr},
				sink,
				WithEnforcerClock(fixedClock(ts)),
				WithEnforcerIDFunc(fixedID(id)),
			)
			if err != nil {
				t.Fatalf("ctor: %v", err)
			}
			dec, runErr := m.fn(enf, context.Background(), "tenant-a", Region("us-east-1"))
			if runErr == nil {
				t.Fatal("expected propagated store error")
			}
			if !errors.Is(runErr, storeErr) {
				t.Fatalf("expected store error wrapped, got %v", runErr)
			}
			if dec.Allowed {
				t.Fatalf("store failure must deny: %+v", dec)
			}
			if dec.Kind != ViolationUnspecified {
				t.Fatalf("store-failure kind should be Unspecified, got %v", dec.Kind)
			}
			if dec.Reason != "residency: policy store failure" {
				t.Fatalf("reason: %q", dec.Reason)
			}
			evs := sink.Decisions()
			if len(evs) != 1 {
				t.Fatalf("expected 1 audit event, got %d", len(evs))
			}
			if evs[0].Kind != "UNKNOWN" {
				t.Fatalf("store-failure event kind: %q", evs[0].Kind)
			}
		})
	}
}

func TestEnforcer_AuditOnlyLayering(t *testing.T) {
	region := Region("eu-central-1")
	for _, m := range allMethods() {
		m := m
		t.Run(m.name, func(t *testing.T) {
			enf, _, _, _ := newTestEnforcer(t)
			dec, err := m.fn(enf, context.Background(), "tenant-a", region)
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if m.name == "AuditExport" {
				if !dec.Allowed {
					t.Fatalf("audit-export must allow eu-central-1: %+v", dec)
				}
				return
			}
			if dec.Allowed {
				t.Fatalf("%s must deny audit-only region eu-central-1: %+v", m.name, dec)
			}
			if dec.Hint.Region != Region("us-east-1") {
				t.Fatalf("hint region: want us-east-1 got %q", dec.Hint.Region)
			}
		})
	}
}

func TestEnforcer_SinkFailure_AllowOverridden(t *testing.T) {
	sinkErr := errors.New("sink down")
	ts := time.Date(2026, 5, 28, 23, 0, 0, 0, time.UTC)
	enf, err := NewDefaultEnforcer(
		seededStore(t, testPolicy()),
		&erroringSink{err: sinkErr},
		WithEnforcerClock(fixedClock(ts)),
		WithEnforcerIDFunc(fixedID("evt-sink")),
	)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	dec, runErr := enf.CheckRegistration(context.Background(), "tenant-a", Region("us-east-1"))
	if !errors.Is(runErr, sinkErr) {
		t.Fatalf("expected sink error, got %v", runErr)
	}
	if dec.Allowed {
		t.Fatalf("allow path with sink failure must override to deny: %+v", dec)
	}
	if dec.Kind != ViolationUnspecified {
		t.Fatalf("override kind: want Unspecified got %v", dec.Kind)
	}
	if dec.Reason != "residency: sink failure" {
		t.Fatalf("override reason: %q", dec.Reason)
	}
}

func TestEnforcer_SinkFailure_DenyPreserved(t *testing.T) {
	sinkErr := errors.New("sink down")
	ts := time.Date(2026, 5, 28, 23, 0, 0, 0, time.UTC)
	enf, err := NewDefaultEnforcer(
		seededStore(t, testPolicy()),
		&erroringSink{err: sinkErr},
		WithEnforcerClock(fixedClock(ts)),
		WithEnforcerIDFunc(fixedID("evt-sink2")),
	)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	dec, runErr := enf.CheckRegistration(context.Background(), "tenant-a", Region("ap-south-1"))
	if !errors.Is(runErr, sinkErr) {
		t.Fatalf("expected sink error, got %v", runErr)
	}
	if dec.Allowed {
		t.Fatalf("deny path with sink failure must remain deny: %+v", dec)
	}
	if dec.Kind != ViolationRegistration {
		t.Fatalf("preserved kind: want Registration got %v", dec.Kind)
	}
	if dec.Reason != "residency: source region not in allowed_regions" {
		t.Fatalf("preserved reason: %q", dec.Reason)
	}
	if dec.Hint.Region != Region("us-east-1") {
		t.Fatalf("preserved hint: %q", dec.Hint.Region)
	}
}

func TestEnforcer_ConcurrentRequest(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), testPolicy()); err != nil {
		t.Fatalf("seed a: %v", err)
	}
	if err := store.Put(context.Background(), ResidencyPolicy{
		Tenant:         "tenant-b",
		Primary:        "us-west-2",
		AllowedRegions: []Region{"us-west-2"},
	}); err != nil {
		t.Fatalf("seed b: %v", err)
	}
	enf, err := NewDefaultEnforcer(
		store,
		NewFakeSink(),
		WithEnforcerIDFunc(counterID()),
	)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	const n = 64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			tenant := "tenant-a"
			region := Region("us-east-1")
			if i%2 == 0 {
				tenant = "tenant-b"
				region = Region("us-west-2")
			}
			dec, err := enf.CheckRequest(context.Background(), tenant, region)
			if err != nil {
				t.Errorf("call %d: %v", i, err)
				return
			}
			if !dec.Allowed {
				t.Errorf("call %d: unexpected deny: %+v", i, dec)
			}
		}()
	}
	wg.Wait()
}

func TestEnforcer_DeterministicID_InjectedTakesPrecedence(t *testing.T) {
	ts := time.Date(2026, 5, 28, 23, 0, 0, 0, time.UTC)
	id := "pinned-evt"
	sink := NewFakeSink()
	enf, err := NewDefaultEnforcer(
		seededStore(t, testPolicy()),
		sink,
		WithEnforcerClock(fixedClock(ts)),
		WithEnforcerIDFunc(fixedID(id)),
	)
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	if _, err := enf.CheckRequest(context.Background(), "tenant-a", Region("us-east-1")); err != nil {
		t.Fatalf("call: %v", err)
	}
	evs := sink.Decisions()
	if len(evs) != 1 {
		t.Fatalf("expected 1 event, got %d", len(evs))
	}
	if evs[0].EventID != id {
		t.Fatalf("event id: want %q got %q", id, evs[0].EventID)
	}
	if !evs[0].Timestamp.Equal(ts) {
		t.Fatalf("event ts: want %v got %v", ts, evs[0].Timestamp)
	}
}
