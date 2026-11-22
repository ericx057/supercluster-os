package snowflake

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func TestStreamImplementsRowReader(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cols := []string{"ID", "SCORE", "NAME", "ACTIVE", "CREATED", "NOTE"}
	drv := &fakeDriver{pollState: base.JobSucceeded, chunkResp: base.Chunk{
		Columns: cols,
		Rows: []core.Row{
			{Values: []any{int64(1), 1.5, "a", true, ts, nil}},
			{Values: []any{int64(2), 2.5, "b", false, ts, "x"}},
		},
		Done: true,
	}}
	a := newRowFilterTestAdapter(t, drv)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	s, err := a.Stream(context.Background(), conn, core.Query{Target: "ACCOUNTS", Filter: tenantFilter()})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = s.Close() }()
	rr, ok := s.(core.RowReader)
	if !ok {
		t.Fatalf("stream %T does not implement core.RowReader", s)
	}
	var rows [][]any
	for s.Next(context.Background()) {
		if !reflect.DeepEqual(rr.Columns(), cols) {
			t.Fatalf("Columns = %v", rr.Columns())
		}
		rows = append(rows, append([]any(nil), rr.Row()...))
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	want := [][]any{{int64(1), 1.5, "a", true, ts, nil}, {int64(2), 2.5, "b", false, ts, "x"}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("rows = %#v, want %#v", rows, want)
	}
	drv.mu.Lock()
	sql := drv.lastSubmit.SQL
	drv.mu.Unlock()
	if want := `SELECT * FROM "ACCOUNTS" WHERE "TENANT_ID" = ?`; sql != want {
		t.Errorf("SQL = %q, want %q", sql, want)
	}
}

func TestStreamDropsRedactedColumn(t *testing.T) {
	svc := snowflakeBuildService(t, `
schema_version: 1
agents:
  reader:
    sources:
      sf_prod:
        operations:
          - verb: read
            tables: [ACCOUNTS]
            columns:
              exclude: [SSN]
`)
	for name, proj := range map[string][]string{"projected": {"ID", "SSN"}, "select_all": nil} {
		t.Run(name, func(t *testing.T) {
			drv := &fakeDriver{pollState: base.JobSucceeded, chunkResp: base.Chunk{
				Columns: []string{"ID", "SSN", "ssn"}, Rows: []core.Row{{Values: []any{int64(1), "123", "456"}}}, Done: true,
			}}
			a := newRowFilterTestAdapter(t, drv, WithPolicyGate(policy.NewGate(svc)), WithPolicyService(svc),
				WithPolicyCaller(policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "acme"}), WithPolicySource("sf_prod"))
			conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "sf_prod", AdapterID: "snowflake"})
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			s, err := a.Stream(context.Background(), conn, core.Query{Target: "ACCOUNTS", Projection: proj})
			if err != nil {
				t.Fatalf("Stream: %v", err)
			}
			defer func() { _ = s.Close() }()
			rr := s.(core.RowReader)
			n := 0
			for s.Next(context.Background()) {
				n++
				if !reflect.DeepEqual(rr.Columns(), []string{"ID"}) || !reflect.DeepEqual(rr.Row(), []any{int64(1)}) {
					t.Fatalf("row %v %v, want only ID", rr.Columns(), rr.Row())
				}
			}
			if err := s.Err(); err != nil || n != 1 {
				t.Fatalf("rows = %d err = %v", n, err)
			}
			drv.mu.Lock()
			sql := drv.lastSubmit.SQL
			drv.mu.Unlock()
			if strings.Contains(strings.ToUpper(sql), "SSN") {
				t.Fatalf("SQL selects the excluded column: %q", sql)
			}
		})
	}
}

func TestNormalizeSFValue(t *testing.T) {
	ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		dbType string
		scale  int64
		in     any
		want   any
	}{
		{"int", "FIXED", 0, "42", int64(42)},
		{"int overflow stays exact", "FIXED", 0, "99999999999999999999", "99999999999999999999"},
		{"decimal stays exact", "FIXED", 2, "1.50", "1.50"},
		{"real", "REAL", 0, "2.5", 2.5},
		{"real native", "REAL", 0, 2.5, 2.5},
		{"bool string", "BOOLEAN", 0, "true", true},
		{"bool native", "BOOLEAN", 0, false, false},
		{"text", "TEXT", 0, "42", "42"},
		{"date", "DATE", 0, ts, ts},
		{"null", "FIXED", 0, nil, nil},
	}
	for _, tc := range cases {
		if got := normalizeSFValue(tc.dbType, tc.scale, tc.in); got != tc.want {
			t.Errorf("%s: got %#v, want %#v", tc.name, got, tc.want)
		}
	}
}
