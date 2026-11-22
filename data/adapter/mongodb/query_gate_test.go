package mongodb

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const mongoPolicyFiltersRequiredYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      mongo_prod:
        operations:
          - verb: read
            tables: [orders]
            filters_required: [tenant_region]
`

const mongoPolicyRedactYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      mongo_prod:
        operations:
          - verb: read
            tables: [orders]
            columns:
              exclude: [pii_ssn]
`

func findOps(conn core.Connection) []recordedOp {
	var out []recordedOp
	for _, op := range conn.(*mongoConnection).db.(*fakeDatabase).Tape() {
		if op.Kind == "Find" {
			out = append(out, op)
		}
	}
	return out
}

func ordersQuery(projection ...string) core.Query {
	return core.Query{Operation: core.OperationSelect, Target: "orders", Projection: projection}
}

func TestQuery_DeniedReadNeverReachesDriver(t *testing.T) {
	t.Parallel()
	a, conn := newGatedAdapter(t, mongoBuildService(t, mongoPolicyDenyYAML))
	_, err := a.Query(context.Background(), conn, ordersQuery())
	assertCoreCode(t, err, core.PERMISSION_DENIED)
	if ops := findOps(conn); len(ops) != 0 {
		t.Fatalf("driver saw %d Find calls after deny", len(ops))
	}
}

func TestQuery_RowFilterAppliedToFind(t *testing.T) {
	t.Parallel()
	a, conn := newGatedAdapter(t, mongoBuildService(t, mongoPolicyRowFilterYAML))
	q := ordersQuery()
	q.Filter = core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}}}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: %v", err)
	}
	ops := findOps(conn)
	if len(ops) != 1 {
		t.Fatalf("Find calls = %d, want 1", len(ops))
	}
	got := fmt.Sprint(ops[0].Filter)
	for _, want := range []string{"tenant_id", "acme", "status", "open"} {
		if !strings.Contains(got, want) {
			t.Errorf("Find filter %s missing %q", got, want)
		}
	}
}

func TestQuery_FiltersRequiredPolicyDeniesUntilFilterSupplied(t *testing.T) {
	t.Parallel()
	a, conn := newGatedAdapter(t, mongoBuildService(t, mongoPolicyFiltersRequiredYAML))
	_, err := a.Query(context.Background(), conn, ordersQuery())
	assertCoreCode(t, err, core.PERMISSION_DENIED)
	if ops := findOps(conn); len(ops) != 0 {
		t.Fatalf("driver saw %d Find calls after filters_required deny", len(ops))
	}

	q := ordersQuery()
	q.Filter = core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant_region", Values: []core.FilterValue{core.NewStringFilterValue("eu")}}}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query with required filter: %v", err)
	}

	_, err = a.Stream(context.Background(), conn, ordersQuery())
	assertCoreCode(t, err, core.PERMISSION_DENIED)
}

func TestQuery_RedactedColumnAbsentFromOutput(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		proj []string
		want map[string]int
	}{
		{"explicit_projection", []string{"id", "pii_ssn", "pii_ssn.last4"}, map[string]int{"id": 1}},
		{"all_fields", nil, map[string]int{"pii_ssn": 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, conn := newGatedAdapter(t, mongoBuildService(t, mongoPolicyRedactYAML))
			res, err := a.Query(context.Background(), conn, ordersQuery(tc.proj...))
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if !res.Redacted || !reflect.DeepEqual(res.RedactedColumns, []string{"pii_ssn"}) {
				t.Errorf("result redaction = %v %v", res.Redacted, res.RedactedColumns)
			}
			ops := findOps(conn)
			if len(ops) != 1 || !reflect.DeepEqual(ops[0].FindOpts.Projection, tc.want) {
				t.Fatalf("Find projection = %+v, want %v", ops, tc.want)
			}
		})
	}
}

func TestStream_RedactedColumnNeverStreamed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		proj []string
		want map[string]int
	}{
		{"explicit_projection", []string{"id", "pii_ssn"}, map[string]int{"id": 1}},
		{"all_fields", nil, map[string]int{"pii_ssn": 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, conn := newGatedAdapter(t, mongoBuildService(t, mongoPolicyRedactYAML))
			conn.(*mongoConnection).db.(*fakeDatabase).Collection("orders").(*fakeCollection).
				Seed(map[string]any{"id": "1", "pii_ssn": "123", "PII_SSN": "456"})
			rs, err := a.Stream(context.Background(), conn, ordersQuery(tc.proj...))
			if err != nil {
				t.Fatalf("Stream: %v", err)
			}
			defer func() { _ = rs.Close() }()
			cols, rows := drainReader(t, rs)
			if !reflect.DeepEqual(cols, []string{"id"}) || len(rows) != 1 {
				t.Fatalf("columns = %v rows = %v, want only id", cols, rows)
			}
			if ops := findOps(conn); len(ops) != 1 || !reflect.DeepEqual(ops[0].FindOpts.Projection, tc.want) {
				t.Fatalf("Find projection = %+v, want %v", ops, tc.want)
			}
		})
	}
}

func TestStream_DottedRedactionUnderReturnedParentRefuses(t *testing.T) {
	t.Parallel()
	yaml := strings.Replace(mongoPolicyRedactYAML, "[pii_ssn]", "[meta.class]", 1)
	for _, parent := range []string{"meta", "Meta"} {
		a, conn := newGatedAdapter(t, mongoBuildService(t, yaml))
		conn.(*mongoConnection).db.(*fakeDatabase).Collection("orders").(*fakeCollection).
			Seed(map[string]any{"id": "1", parent: map[string]any{"class": "restricted"}})
		ctx := policy.WithAuthorizedRead(context.Background(), mongoFinanceCaller(),
			policy.Operation{Verb: policy.VerbRead, Source: "mongo_prod", Table: "orders"}, "meta.class")
		rs, err := a.Stream(ctx, conn, ordersQuery())
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		for rs.Next(ctx) {
			t.Fatalf("%s: row leaked: %v", parent, rs.(core.RowReader).Row())
		}
		assertCoreCode(t, rs.Err(), core.FEATURE_DISABLED)
		_ = rs.Close()
		if ops := findOps(conn); len(ops) != 1 || !reflect.DeepEqual(ops[0].FindOpts.Projection, map[string]int{"meta.class": 0}) {
			t.Fatalf("Find projection = %+v, want the dotted path excluded", ops)
		}
	}
}

func TestRedactProjection_OnlyExcludedFieldsRefuses(t *testing.T) {
	t.Parallel()
	_, err := redactProjection([]string{"pii_ssn", "pii_ssn.last4"}, []string{"pii_ssn"})
	assertCoreCode(t, err, core.FEATURE_DISABLED)

	_, err = redactProjection([]string{"id", "Profile"}, []string{"profile.ssn"})
	assertCoreCode(t, err, core.FEATURE_DISABLED)
	got, err := redactProjection([]string{"id", "PII_SSN"}, []string{"pii_ssn"})
	if err != nil || !reflect.DeepEqual(got, map[string]int{"id": 1}) {
		t.Fatalf("case variant of a redacted field kept: %v %v", got, err)
	}
}

func TestQuery_RedactedSubPathUnderProjectedParentRefused(t *testing.T) {
	t.Parallel()
	yaml := strings.Replace(mongoPolicyRedactYAML, "[pii_ssn]", "[profile.ssn]", 1)
	a, conn := newGatedAdapter(t, mongoBuildService(t, yaml))
	_, err := a.Query(context.Background(), conn, ordersQuery("id", "profile"))
	assertCoreCode(t, err, core.FEATURE_DISABLED)
	if ops := findOps(conn); len(ops) != 0 {
		t.Fatalf("driver saw %d Find calls", len(ops))
	}
}

func TestQuery_FailsClosedWhenDirectivesUnrecoverable(t *testing.T) {
	t.Parallel()
	a, conn := newGatedAdapter(t, mongoBuildServiceFor(t, mongoPolicyRedactYAML, "other_tenant"))
	_, err := a.Query(context.Background(), conn, ordersQuery("id", "pii_ssn"))
	assertCoreCode(t, err, core.FEATURE_DISABLED)
	if ops := findOps(conn); len(ops) != 0 {
		t.Fatalf("driver saw %d Find calls", len(ops))
	}
}

func TestQuery_NilGateUnchanged(t *testing.T) {
	t.Parallel()
	a, conn := newGatedAdapter(t, nil)
	res, err := a.Query(context.Background(), conn, ordersQuery("id", "pii_ssn"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	ops := findOps(conn)
	if res.Redacted || len(ops) != 1 || !reflect.DeepEqual(ops[0].FindOpts.Projection, map[string]int{"id": 1, "pii_ssn": 1}) {
		t.Fatalf("legacy query changed: redacted=%v ops=%+v", res.Redacted, ops)
	}
}
