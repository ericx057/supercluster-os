package federation

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type projectingAdapter struct {
	countingAdapter
	last atomic.Pointer[core.Query]
}

func (a *projectingAdapter) Stream(_ context.Context, _ core.Connection, q core.Query) (core.ResultStream, error) {
	a.last.Store(&q)
	all := []string{"id", "amount", "status", "tenant"}
	data := [][]any{
		{int64(1), int64(10), "open", "acme"},
		{int64(2), int64(20), "open", "globex"},
		{int64(3), int64(30), "closed", "acme"},
	}
	cols := q.Projection
	if len(cols) == 0 {
		cols = all
	}
	rows := make([][]any, 0, len(data))
	for _, d := range data {
		var r []any
		for _, c := range cols {
			if i := slices.Index(all, c); i >= 0 {
				r = append(r, d[i])
			}
		}
		rows = append(rows, r)
	}
	return &fakeStream{cols: slices.Clone(cols), rows: rows}, nil
}

func rowFilterPolicy(filter string) string {
	return `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            row_filter: "` + filter + `"
`
}

func runProjected(t *testing.T, filter string, projection ...string) (legRows, *projectingAdapter) {
	t.Helper()
	ad := &projectingAdapter{}
	gate, svc := buildGate(t, rowFilterPolicy(filter))
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := testDeps(&ad.countingAdapter)
	d.Adapter = ad
	d.Op = readOpFor("crm")
	d.Meta = result.PolicyMeta{Tenant: "acme", PolicyVersion: 1}
	leg := testLeg()
	leg.Query.Projection = projection
	lr, err := executeLeg(context.Background(), g, testPrincipal, leg, d, 100)
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	return lr, ad
}

func ids(t *testing.T, rows []result.Row) []int64 {
	t.Helper()
	var out []int64
	for _, r := range rows {
		for _, c := range r.Columns {
			if c.Name == "id" {
				out = append(out, c.Value.Int64Val)
			}
		}
	}
	return out
}

func TestExecuteLeg_TenantRowFilterOnUnprojectedColumn(t *testing.T) {
	lr, ad := runProjected(t, "row['tenant'] == caller.tenant_id", "id", "amount")
	if got := ids(t, lr.Rows); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("ids = %v, want [1 3] (acme rows only)", got)
	}
	if findField(lr.Rows, "tenant") {
		t.Fatal("tenant column leaked to the caller")
	}
	if p := ad.last.Load().Projection; !slices.Contains(p, "tenant") {
		t.Fatalf("backend projection %v lacks the filter column", p)
	}
}

func TestExecuteLeg_OperatorRowFilterOnUnprojectedColumn(t *testing.T) {
	lr, _ := runProjected(t, "row['status'] == 'open'", "id", "amount")
	if got := ids(t, lr.Rows); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("ids = %v, want [1 2] (status=open)", got)
	}
	if findField(lr.Rows, "status") {
		t.Fatal("status column leaked to the caller")
	}
}

func TestExecuteLeg_ContentSHACoversOnlyReturnedColumns(t *testing.T) {
	lr, _ := runProjected(t, "row['tenant'] == caller.tenant_id", "id", "amount")
	_, stats, err := result.NewHasher(false).Apply(context.Background(), lr.Rows, result.PolicyMeta{})
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	if lr.ContentSHA != stats.ContentSHA256 {
		t.Fatalf("ContentSHA %s != hash of returned rows %s", lr.ContentSHA, stats.ContentSHA256)
	}
}

func TestExecuteLeg_EmptyProjectionUnchanged(t *testing.T) {
	lr, ad := runProjected(t, "row['tenant'] == caller.tenant_id")
	if p := ad.last.Load().Projection; len(p) != 0 {
		t.Fatalf("backend projection = %v, want empty (select all)", p)
	}
	if got := ids(t, lr.Rows); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("ids = %v, want [1 3]", got)
	}
	if !findField(lr.Rows, "tenant") {
		t.Fatal("select-all must still return the tenant column")
	}
}

func TestExecuteLeg_RowFilterWideningIsInvisibleToTheGate(t *testing.T) {
	ad, console, err := runColLeg(t, `            row_filter: "row['salary'] == 'x'"`, colLeg("id"))
	wantMessage(t, err, core.FEATURE_DISABLED, "leg_row_filter_column_absent")
	if n := console.submits.Load(); n != 0 {
		t.Fatalf("approval submits = %d, want 0 (salary is not the caller's column)", n)
	}
	if p := ad.last.Load().Projection; !slices.Equal(p, []string{"id", "salary"}) {
		t.Fatalf("backend projection = %v, want [id salary]", p)
	}
}
