package postgres

import (
	"context"
	"slices"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const pgAggregateAuthYAML = `
schema_version: 1
agents:
  gateway_read:
    sources:
      pg_prod:
        operations:
          - verb: aggregate
            tables: "*"
            columns: {exclude: [salary]}
  r:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [employees]
            columns: {exclude: [salary]}
          - verb: aggregate
            tables: [employees]
  agg_only:
    sources:
      pg_prod:
        operations:
          - verb: aggregate
            tables: [employees]
            row_filter: "row['tenant'] == caller.tenant_id"
`

func TestRunGate_AggregateAuthorizationKeepsAggregateColumns(t *testing.T) {
	t.Parallel()
	svc := pgBuildService(t, pgAggregateAuthYAML)
	static := policy.Caller{AgentID: "data-gateway", Role: "gateway_read", TenantID: "acme"}
	a, _ := pgMakeAdapterWithGate(t, svc, static)
	agg := policy.Operation{Verb: policy.VerbAggregate, Source: "pg_prod", Table: "employees"}
	cols := []string{"dept", "salary"}

	ctx := policy.WithAuthorizedRead(context.Background(), policy.Caller{AgentID: "a", Role: "r", TenantID: "acme"}, agg)
	allow, d, err := a.runGate(ctx, policy.VerbRead, "", "employees", cols, nil, 0, 0)
	if !allow || err != nil {
		t.Fatalf("allow=%v err=%v", allow, err)
	}
	if slices.Contains(d.RedactColumns, "salary") {
		t.Fatalf("salary redacted under an aggregate authorization: %v", d.RedactColumns)
	}

	ctx = policy.WithAuthorizedRead(context.Background(), policy.Caller{AgentID: "a", Role: "agg_only", TenantID: "acme"}, agg)
	allow, d, err = a.runGate(ctx, policy.VerbRead, "", "employees", cols, nil, 0, 0)
	if !allow || err != nil {
		t.Fatalf("aggregate-only: allow=%v err=%v", allow, err)
	}
	if d.RowFilter.Root.Op == core.FilterOpUnspecified {
		t.Fatal("the aggregate rule's tenant row filter was not recovered")
	}

	ctx = policy.WithAuthorizedRead(context.Background(), policy.Caller{AgentID: "a", Role: "r", TenantID: "globex"}, agg)
	if allow, _, _ := a.runGate(ctx, policy.VerbRead, "", "employees", cols, nil, 0, 0); allow {
		t.Fatal("an unauthorized inner read was allowed via gateway_read's aggregate rule")
	}
}
