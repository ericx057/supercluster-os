package snowflake

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func tenantFilter() core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "TENANT_ID", Values: []core.FilterValue{core.NewStringFilterValue("acme")},
	}}
}

func TestQueryCompilesStructuredFilterIntoSubmittedSQL(t *testing.T) {
	drv := &fakeDriver{pollState: base.JobSucceeded, chunkResp: base.Chunk{Done: true}}
	a := newRowFilterTestAdapter(t, drv)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	q := core.Query{Target: "ACCOUNTS", Projection: []string{"ID"}, Filter: tenantFilter(), Limit: 5}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: %v", err)
	}
	drv.mu.Lock()
	req := drv.lastSubmit
	drv.mu.Unlock()
	if want := `SELECT "ID" FROM "ACCOUNTS" WHERE "TENANT_ID" = ? LIMIT ?`; req.SQL != want {
		t.Errorf("SQL = %q, want %q", req.SQL, want)
	}
	var got []any
	for _, p := range req.Parameters {
		if p.Name != "" {
			t.Errorf("param name = %q, want positional", p.Name)
		}
		got = append(got, p.Value)
	}
	if want := []any{"acme", int64(5)}; !reflect.DeepEqual(got, want) {
		t.Errorf("params = %#v, want %#v", got, want)
	}
}

func TestQueryRefusesFilterWithPrerenderedSQL(t *testing.T) {
	drv := &fakeDriver{pollState: base.JobSucceeded, chunkResp: base.Chunk{Done: true}}
	a := newRowFilterTestAdapter(t, drv)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Query(context.Background(), conn, core.Query{Target: "ACCOUNTS", Cursor: "SELECT * FROM ACCOUNTS", Filter: tenantFilter()})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
	if n := drv.submitCalls.Load(); n != 0 {
		t.Errorf("SubmitJob called %d times, want 0", n)
	}
}

func TestToBaseQueryRegexUsesRegexpInstr(t *testing.T) {
	bq, err := toBaseQuery(core.Query{Target: "T", Filter: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpRegex, Field: "EMAIL", Values: []core.FilterValue{core.NewStringFilterValue("@x")},
	}}})
	if err != nil {
		t.Fatalf("toBaseQuery: %v", err)
	}
	if want := `SELECT * FROM "T" WHERE REGEXP_INSTR("EMAIL", ?) > 0`; bq.SQL != want {
		t.Errorf("SQL = %q, want %q", bq.SQL, want)
	}
}
