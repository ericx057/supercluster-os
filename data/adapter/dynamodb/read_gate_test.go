package dynamodb_test

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const dynReadRowFilterYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      dynamo_prod:
        operations:
          - verb: read
            tables: [Orders]
            row_filter: "row['tenant_id'] == caller.tenant_id"
`

const dynReadRedactYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      dynamo_prod:
        operations:
          - verb: read
            tables: [Orders]
            columns:
              exclude: [pii_ssn]
`

const dynReadFiltersRequiredYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      dynamo_prod:
        operations:
          - verb: read
            tables: [Orders]
            filters_required: [sk]
`

func gatedReadFixture(t *testing.T, svc *policy.Service) (*queryFixture, *atomic.Int32) {
	t.Helper()
	fx := newQueryFixture(t, "pk", "sk", true,
		dyn.WithPolicyGate(policy.NewGate(svc)),
		dyn.WithPolicyCaller(dynFinanceCaller()),
		dyn.WithPolicySource("dynamo_prod"),
	)
	wc := fx.drv.lastClient(t)
	seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV("0"), "tenant_id": attrSV("acme"), "pii_ssn": attrSV("111")})
	seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV("1"), "tenant_id": attrSV("other"), "pii_ssn": attrSV("222")})
	seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV("2"), "pii_ssn": attrSV("333")})
	seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV("3"), "tenant_id": attrSV("acme"), "pii_ssn": attrSV("444")})
	var calls atomic.Int32
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		calls.Add(1)
		return wc.inner.Query(ctx, in)
	})
	return fx, &calls
}

func streamRows(t *testing.T, rs core.ResultStream) ([]string, [][]any, error) {
	t.Helper()
	defer func() { _ = rs.Close() }()
	rr := rs.(core.RowReader)
	var rows [][]any
	for rs.Next(context.Background()) {
		rows = append(rows, append([]any(nil), rr.Row()...))
	}
	return rr.Columns(), rows, rs.Err()
}

func wantCode(t *testing.T, err error, code core.ErrorCode) {
	t.Helper()
	if ce, ok := err.(*core.Error); !ok || ce.Code != code {
		t.Fatalf("err = %v, want %v", err, code)
	}
}

func TestReadGate_DenyNeverReachesDriver(t *testing.T) {
	t.Parallel()
	fx, calls := gatedReadFixture(t, dynBuildService(t, dynPolicyDenyYAML))
	_, err := fx.a.Query(context.Background(), fx.conn, makeStreamQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	_, err = fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	if calls.Load() != 0 {
		t.Fatalf("driver saw %d Query calls after deny", calls.Load())
	}
}

func TestReadGate_FiltersRequired(t *testing.T) {
	t.Parallel()
	fx, calls := gatedReadFixture(t, dynBuildService(t, dynReadFiltersRequiredYAML))
	pkOnly := makeQuery("Orders", qeq("pk", core.NewStringFilterValue("a")))
	_, err := fx.a.Query(context.Background(), fx.conn, pkOnly)
	wantCode(t, err, core.PERMISSION_DENIED)
	_, err = fx.a.Stream(context.Background(), fx.conn, pkOnly)
	wantCode(t, err, core.PERMISSION_DENIED)
	if calls.Load() != 0 {
		t.Fatalf("driver saw %d Query calls", calls.Load())
	}
	if _, err := fx.a.Query(context.Background(), fx.conn, makeStreamQuery()); err != nil {
		t.Fatalf("Query with required filter: %v", err)
	}
}

func TestReadGate_RowFilterApplied(t *testing.T) {
	t.Parallel()
	fx, _ := gatedReadFixture(t, dynBuildService(t, dynReadRowFilterYAML))
	res, err := fx.a.Query(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("Query RowCount = %d, want 2 (acme rows only)", res.RowCount)
	}

	q := makeStreamQuery()
	q.Projection = []string{"sk", "tenant_id"}
	rs, err := fx.a.Stream(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_, rows, err := streamRows(t, rs)
	if err != nil {
		t.Fatalf("Err: %v", err)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i][0].(int64) < rows[j][0].(int64) })
	want := [][]any{{int64(0), "acme"}, {int64(3), "acme"}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %v, want %v (other tenant and tenant-less rows dropped)", rows, want)
	}
}

func TestReadGate_RowFilterColumnNotProjectedRefuses(t *testing.T) {
	t.Parallel()
	fx, _ := gatedReadFixture(t, dynBuildService(t, dynReadRowFilterYAML))
	q := makeStreamQuery()
	q.Projection = []string{"sk"}
	rs, err := fx.a.Stream(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_, rows, err := streamRows(t, rs)
	wantCode(t, err, core.FEATURE_DISABLED)
	if len(rows) != 0 {
		t.Fatalf("rows leaked: %v", rows)
	}
}

func TestReadGate_RedactedColumnNeverAppears(t *testing.T) {
	t.Parallel()
	fx, _ := gatedReadFixture(t, dynBuildService(t, dynReadRedactYAML))
	res, err := fx.a.Query(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if !res.Redacted || !reflect.DeepEqual(res.RedactedColumns, []string{"pii_ssn"}) {
		t.Fatalf("Query redaction = %v %v", res.Redacted, res.RedactedColumns)
	}
	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	cols, rows, err := streamRows(t, rs)
	if err != nil {
		t.Fatalf("Err: %v", err)
	}
	if len(rows) != 4 || strings.Contains(strings.Join(cols, ","), "pii_ssn") {
		t.Fatalf("cols = %v rows = %v", cols, rows)
	}
	for _, r := range rows {
		for _, v := range r {
			if s, _ := v.(string); s == "111" || s == "444" {
				t.Fatalf("redacted value leaked in %v", r)
			}
		}
	}
}

func TestReadGate_FailsClosedWhenDirectivesUnrecoverable(t *testing.T) {
	t.Parallel()
	fx, calls := gatedReadFixture(t, dynBuildServiceFor(t, dynReadRedactYAML, "other_tenant"))
	_, err := fx.a.Query(context.Background(), fx.conn, makeStreamQuery())
	wantCode(t, err, core.FEATURE_DISABLED)
	_, err = fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	wantCode(t, err, core.FEATURE_DISABLED)
	if calls.Load() != 0 {
		t.Fatalf("driver saw %d Query calls", calls.Load())
	}
}
