package conformance

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNoopAdapter_ID(t *testing.T) {
	a := NewNoopAdapter()
	if a.ID() == "" {
		t.Fatal("ID() returned empty AdapterID")
	}
	if !strings.Contains(string(a.ID()), "noop") {
		t.Errorf("ID() = %q; expected substring 'noop' so audit can flag it", a.ID())
	}
}

func TestNoopAdapter_Version(t *testing.T) {
	a := NewNoopAdapter()
	v := a.Version()
	if v == "" {
		t.Fatal("Version() returned empty string")
	}
}

func TestNoopAdapter_Introspect(t *testing.T) {
	a := NewNoopAdapter()
	cfg := core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer a.Close(conn)
	schema, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect failed: %v", err)
	}
	if schema.TenantID != "t-A" {
		t.Errorf("TenantID = %q, want %q", schema.TenantID, "t-A")
	}
	if schema.SourceID != "s-1" {
		t.Errorf("SourceID = %q, want %q", schema.SourceID, "s-1")
	}
	if schema.AdapterVersion == "" {
		t.Error("AdapterVersion is empty; must be populated")
	}
}

func TestNoopAdapter_Introspect_AfterClose(t *testing.T) {
	a := NewNoopAdapter()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"})
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	_, err = a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("Introspect after Close returned nil error")
	}
	if _, ok := err.(*core.Error); !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
}

func TestNoopAdapter_Connect_PreCancelled(t *testing.T) {
	a := NewNoopAdapter()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := a.Connect(ctx, core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"})
	if err == nil {
		t.Fatal("Connect with pre-cancelled ctx returned nil error")
	}
}

func TestNoopAdapter_Connect_EmptySourceID(t *testing.T) {
	a := NewNoopAdapter()
	_, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t-A"})
	if err == nil {
		t.Fatal("Connect with empty SourceID returned nil error")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("expected INVALID_QUERY, got %v", ce.Code)
	}
}

func TestNoopAdapter_Ping_AfterClose(t *testing.T) {
	a := NewNoopAdapter()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"})
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	_ = a.Close(conn)
	err = a.Ping(context.Background(), conn)
	if err == nil {
		t.Fatal("Ping after Close returned nil")
	}
}

func TestNoopAdapter_HealthCheck_AfterClose(t *testing.T) {
	a := NewNoopAdapter()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"})
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	_ = a.Close(conn)
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck after Close failed unexpectedly: %v", err)
	}
	if h.Status != core.HealthUnhealthy {
		t.Errorf("Status = %v, want HealthUnhealthy", h.Status)
	}
	if h.CircuitState != core.CircuitOpen {
		t.Errorf("CircuitState = %v, want CircuitOpen", h.CircuitState)
	}
}

func TestNoopAdapter_Mutate_RequiresIdempotency_OnNonInsert(t *testing.T) {
	a := NewNoopAdapter()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"})
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer a.Close(conn)
	m := core.Mutation{
		Source: "s-1", Verb: core.MutationVerbUpdate, Target: "users",
	}
	_, err = a.Mutate(context.Background(), conn, m)
	if err == nil {
		t.Fatal("Mutate(Update) without IdempotencyKey returned nil error")
	}
}

func TestNoopAdapter_Close_NilConnection(t *testing.T) {
	a := NewNoopAdapter()
	if err := a.Close(nil); err != nil {
		t.Errorf("Close(nil) returned %v, want nil", err)
	}
}

func TestNoopAdapter_ForeignConnection_RejectedEverywhere(t *testing.T) {
	a := NewNoopAdapter()
	foreign := foreignConn{}
	ctx := context.Background()

	if err := a.Ping(ctx, foreign); err == nil {
		t.Error("Ping accepted foreign Connection")
	}
	if _, err := a.HealthCheck(ctx, foreign); err == nil {
		t.Error("HealthCheck accepted foreign Connection")
	}
	if _, err := a.Introspect(ctx, foreign); err == nil {
		t.Error("Introspect accepted foreign Connection")
	}
	if _, err := a.Query(ctx, foreign, core.Query{Target: "x"}); err == nil {
		t.Error("Query accepted foreign Connection")
	}
	if _, err := a.Mutate(ctx, foreign, core.Mutation{Target: "x", Verb: core.MutationVerbInsert}); err == nil {
		t.Error("Mutate accepted foreign Connection")
	}
}

type foreignConn struct{}

func (foreignConn) ID() string   { return "foreign" }
func (foreignConn) Close() error { return nil }

func TestNoopConnectionIDSeq(t *testing.T) {
	cases := []struct {
		in   int64
		want string
	}{
		{0, "0"},
		{42, "42"},
		{-7, "-7"},
		{math.MaxInt64, "9223372036854775807"},
		{math.MinInt64, "-9223372036854775808"},
	}
	for _, c := range cases {
		want := string(noopAdapterID) + "/t/s/" + c.want
		if got := noopConnectionID(c.in, "t", "s"); got != want {
			t.Errorf("noopConnectionID(%d) = %q, want %q", c.in, got, want)
		}
	}
}

func TestCodeNames(t *testing.T) {
	got := codeNames([]core.ErrorCode{core.INVALID_QUERY, core.SOURCE_UNAVAILABLE})
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if got[0] != "INVALID_QUERY" {
		t.Errorf("[0] = %q", got[0])
	}
	if got[1] != "SOURCE_UNAVAILABLE" {
		t.Errorf("[1] = %q", got[1])
	}
}

func TestSuite_Validate(t *testing.T) {
	cases := []struct {
		name string
		s    Suite
		want error
	}{
		{
			name: "missing_factory",
			s:    Suite{},
			want: errMissingFactory,
		},
		{
			name: "missing_tenant",
			s: Suite{
				Factory: func(t *testing.T) core.Adapter { return NewNoopAdapter() },
				Config:  core.ConnectionConfig{SourceID: "s-1"},
			},
			want: errMissingTenant,
		},
		{
			name: "missing_source",
			s: Suite{
				Factory: func(t *testing.T) core.Adapter { return NewNoopAdapter() },
				Config:  core.ConnectionConfig{Tenant: "t-A"},
			},
			want: errMissingSourceID,
		},
		{
			name: "valid",
			s: Suite{
				Factory: func(t *testing.T) core.Adapter { return NewNoopAdapter() },
				Config:  core.ConnectionConfig{Tenant: "t-A", SourceID: "s-1"},
			},
			want: nil,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := c.s.Validate()
			if got != c.want {
				t.Errorf("Validate() = %v, want %v", got, c.want)
			}
		})
	}
}
