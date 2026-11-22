package quality

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type errAnnotationStore struct {
	err error
}

func (e *errAnnotationStore) Put(_ context.Context, _ Annotation) error { return e.err }
func (e *errAnnotationStore) List(_ context.Context, _, _ string) ([]Annotation, error) {
	return nil, nil
}

type errFindingsQueue struct {
	err error
	FindingsQueue
}

func (e *errFindingsQueue) Enqueue(_ context.Context, _ Finding) error { return e.err }

type allowGate struct{ deny bool }

func (g allowGate) AllowProfile(_ context.Context, _ ReadRequest) error {
	if g.deny {
		return core.New(core.INVALID_QUERY, "denied")
	}
	return nil
}

func newTestService(t *testing.T, deny bool) (*Service, FindingsQueue) {
	t.Helper()
	q := NewFindingsQueue()
	svc, err := NewService(NewEngine(), allowGate{deny: deny}, fakePin{"pg": "us-east-1"}, NewMemAnnotationStore(), q)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	return svc, q
}

func TestServiceProfileRaisesFindingAndAnnotates(t *testing.T) {
	svc, q := newTestService(t, false)
	src := &fakeSource{mode: ModePushdown, aggs: []ColumnAgg{{Column: "email", TotalRows: 100, NullCount: 30}}}
	req := ProfileRequest{
		TenantID: "t1", SourceID: "pg", Region: "us-east-1", Source: src,
		Spec: ProfileSpec{Object: "users", Columns: []ColumnSpec{{Name: "email", Thresholds: Thresholds{MaxNullRate: 0.1}}}},
	}
	res, err := svc.Profile(context.Background(), req)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	if res.Object != "users" || len(res.Metrics) == 0 {
		t.Fatalf("result = %+v", res)
	}
	if len(q.Pending("t1")) == 0 {
		t.Error("0.3 null-rate over 0.1 threshold must raise a finding")
	}
}

func TestServiceProfileDeniedByGate(t *testing.T) {
	svc, _ := newTestService(t, true)
	src := &fakeSource{mode: ModePushdown}
	_, err := svc.Profile(context.Background(), ProfileRequest{TenantID: "t1", SourceID: "pg", Region: "us-east-1", Source: src, Spec: ProfileSpec{Object: "users"}})
	if err == nil {
		t.Fatal("gate deny must propagate")
	}
	if src.aggregateCalls != 0 {
		t.Errorf("source must not be read when gate denies: aggregateCalls = %d", src.aggregateCalls)
	}
}

func TestServiceProfileCrossRegionDenied(t *testing.T) {
	svc, _ := newTestService(t, false)
	src := &fakeSource{mode: ModePushdown}
	_, err := svc.Profile(context.Background(), ProfileRequest{TenantID: "t1", SourceID: "pg", Region: "eu-west-1", Source: src, Spec: ProfileSpec{Object: "users"}})
	if err == nil {
		t.Fatal("cross-region profile must be denied")
	}
	if src.aggregateCalls != 0 {
		t.Errorf("source must not be read when residency denies: aggregateCalls = %d", src.aggregateCalls)
	}
}

func TestNewServiceNilDeps(t *testing.T) {
	cases := []struct {
		name   string
		engine *Engine
		gate   ReadGate
		pin    ResidencyPin
		store  AnnotationStore
		queue  FindingsQueue
	}{
		{"nil engine", nil, allowGate{}, fakePin{"pg": "us-east-1"}, NewMemAnnotationStore(), NewFindingsQueue()},
		{"nil gate", NewEngine(), nil, fakePin{"pg": "us-east-1"}, NewMemAnnotationStore(), NewFindingsQueue()},
		{"nil pin", NewEngine(), allowGate{}, nil, NewMemAnnotationStore(), NewFindingsQueue()},
		{"nil store", NewEngine(), allowGate{}, fakePin{"pg": "us-east-1"}, nil, NewFindingsQueue()},
		{"nil queue", NewEngine(), allowGate{}, fakePin{"pg": "us-east-1"}, NewMemAnnotationStore(), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewService(tc.engine, tc.gate, tc.pin, tc.store, tc.queue)
			if err == nil {
				t.Errorf("%s: expected non-nil error for nil dependency", tc.name)
			}
		})
	}
}

func TestWithServiceClockOption(t *testing.T) {
	fixed := time.Unix(1700000000, 0)
	svc, _ := newTestService(t, false)
	WithServiceClock(func() time.Time { return fixed })(svc)
	if svc.now == nil {
		t.Fatal("WithServiceClock set now to nil")
	}
	if !svc.now().Equal(fixed) {
		t.Errorf("clock = %v, want %v", svc.now(), fixed)
	}
	WithServiceClock(nil)(svc)
	if svc.now == nil {
		t.Fatal("nil clock replaced real clock")
	}
}

func TestNewServiceNilOptionIgnored(t *testing.T) {
	svc, err := NewService(NewEngine(), allowGate{}, fakePin{"pg": "us-east-1"}, NewMemAnnotationStore(), NewFindingsQueue(), nil)
	if err != nil {
		t.Fatalf("nil option must be ignored: %v", err)
	}
	if svc == nil {
		t.Fatal("svc is nil")
	}
}

func TestServiceProfileStorePutError(t *testing.T) {
	putErr := core.New(core.INVALID_QUERY, "store fail")
	svc, err := NewService(NewEngine(), allowGate{}, fakePin{"pg": "us-east-1"}, &errAnnotationStore{err: putErr}, NewFindingsQueue())
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	src := &fakeSource{mode: ModePushdown, aggs: []ColumnAgg{{Column: "c", TotalRows: 10}}}
	req := ProfileRequest{
		TenantID: "t1", SourceID: "pg", Region: "us-east-1", Source: src,
		Spec: ProfileSpec{Object: "o", Columns: []ColumnSpec{{Name: "c"}}},
	}
	_, profErr := svc.Profile(context.Background(), req)
	if profErr == nil {
		t.Fatal("store Put error must propagate from Profile")
	}
}

func TestServiceProfileEnqueueError(t *testing.T) {
	enqErr := core.New(core.INVALID_QUERY, "enqueue fail")
	svc, err := NewService(NewEngine(), allowGate{}, fakePin{"pg": "us-east-1"}, NewMemAnnotationStore(), &errFindingsQueue{err: enqErr, FindingsQueue: NewFindingsQueue()})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	src := &fakeSource{mode: ModePushdown, aggs: []ColumnAgg{{Column: "c", TotalRows: 100, NullCount: 30}}}
	req := ProfileRequest{
		TenantID: "t1", SourceID: "pg", Region: "us-east-1", Source: src,
		Spec: ProfileSpec{Object: "o", Columns: []ColumnSpec{{Name: "c", Thresholds: Thresholds{MaxNullRate: 0.1}}}},
	}
	_, profErr := svc.Profile(context.Background(), req)
	if profErr == nil {
		t.Fatal("Enqueue error must propagate from Profile")
	}
}

func TestServiceAckDelegate(t *testing.T) {
	svc, q := newTestService(t, false)
	_ = q.Enqueue(context.Background(), Finding{TenantID: "t1", Object: "users", Column: "email", Family: FamilyCompleteness})
	if err := svc.Ack(context.Background(), "t1", "users", "email", FamilyCompleteness, "alice"); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if len(q.Pending("t1")) != 0 {
		t.Error("finding must be removed after Ack")
	}
}

func TestServiceSweepFindings(t *testing.T) {
	svc, _ := newTestService(t, false)
	n, err := svc.SweepFindings(context.Background())
	if err != nil || n != 0 {
		t.Errorf("SweepFindings() = (%d, %v), want (0, nil)", n, err)
	}
}

func TestServiceProfileConsistencyFindingCarriesInvariantLabel(t *testing.T) {
	svc, _ := newTestService(t, false)
	inv := "ship_date >= order_date"
	src := &fakeSource{
		mode: ModePushdown,
		invs: []InvariantViolation{{Invariant: inv, Violations: 5, TotalRows: 100}},
	}
	req := ProfileRequest{
		TenantID: "t1", SourceID: "pg", Region: "us-east-1", Source: src,
		Spec: ProfileSpec{Object: "orders", Invariants: []string{inv}},
	}
	_, err := svc.Profile(context.Background(), req)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	findings := svc.PendingFindings("t1")
	if len(findings) == 0 {
		t.Fatal("invariant violation must raise a finding")
	}
	if findings[0].Label != inv {
		t.Errorf("finding label = %q, want %q", findings[0].Label, inv)
	}
}
