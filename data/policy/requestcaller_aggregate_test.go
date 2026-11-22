package policy

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestEffectiveInnerOp(t *testing.T) {
	caller := Caller{AgentID: "a", Role: "r", TenantID: "acme"}
	static := Caller{AgentID: "data-gateway", Role: "gateway_read", TenantID: "acme"}
	outer := Operation{Verb: VerbAggregate, Source: "hr", Table: "employees"}
	ctx := WithAuthorizedRead(context.Background(), caller, outer)
	got := EffectiveInnerOp(ctx, static, Operation{Verb: VerbRead, Source: "hr", Table: "employees"})
	if got.Verb != VerbAggregate {
		t.Fatalf("read under an aggregate authorization must resolve as aggregate, got %q", got.Verb)
	}
	if EffectiveInnerOp(ctx, static, Operation{Verb: VerbRead, Source: "hr", Table: "other"}).Verb != VerbRead {
		t.Fatal("another table must not inherit the authorization")
	}
	if EffectiveInnerOp(ctx, static, Operation{Verb: VerbWrite, Source: "hr", Table: "employees"}).Verb != VerbWrite {
		t.Fatal("only reads are lifted")
	}
	if EffectiveInnerOp(context.Background(), static, Operation{Verb: VerbRead}).Verb != VerbRead {
		t.Fatal("no authorization, no change")
	}
	other := Caller{AgentID: "data-gateway", Role: "gateway_read", TenantID: "globex"}
	if EffectiveInnerOp(ctx, other, Operation{Verb: VerbRead, Source: "hr", Table: "employees"}).Verb != VerbRead {
		t.Fatal("another tenant must not inherit the authorization")
	}
	readCtx := WithAuthorizedRead(context.Background(), caller, Operation{Verb: VerbRead, Source: "hr", Table: "employees"})
	if EffectiveInnerOp(readCtx, static, Operation{Verb: VerbRead, Source: "hr", Table: "employees"}).Verb != VerbRead {
		t.Fatal("an outer read authorization must not lift to aggregate")
	}
}

func TestPlaneStrips_OnlyForTheAuthorizedRead(t *testing.T) {
	caller := Caller{AgentID: "a", Role: "r", TenantID: "acme"}
	static := Caller{AgentID: "data-gateway", Role: "gateway_read", TenantID: "acme"}
	read := Operation{Verb: VerbRead, Source: "hr", Table: "employees"}
	ctx := WithAuthorizedRead(context.Background(), caller, read, "tenant_id")
	if got := PlaneStrips(ctx, static, read); len(got) != 1 || got[0] != "tenant_id" {
		t.Fatalf("PlaneStrips = %v, want [tenant_id]", got)
	}
	other := read
	other.Table = "other"
	if got := PlaneStrips(ctx, static, other); got != nil {
		t.Fatalf("another table got %v", got)
	}
	if got := PlaneStrips(WithRequestCaller(context.Background(), caller), static, read); got != nil {
		t.Fatalf("an unauthorized read got %v", got)
	}
}

const aggReadExcludesSalaryYAML = `schema_version: 1
agents:
  r:
    sources:
      hr:
        operations:
          - verb: read
            tables: [employees]
            columns: {exclude: [salary]}
          - verb: aggregate
            tables: [employees]
`

const aggOnlyYAML = `schema_version: 1
agents:
  r:
    sources:
      hr:
        operations:
          - verb: aggregate
            tables: [employees]
            row_filter: "row['tenant'] == caller.tenant_id"
`

func TestCheckInner_AggregateAuthorizesReadWithAggregateDirectives(t *testing.T) {
	cases := map[string]struct {
		yaml       string
		wantFilter bool
	}{
		"read excludes salary, aggregate allows": {yaml: aggReadExcludesSalaryYAML},
		"aggregate only, tenant row filter":      {yaml: aggOnlyYAML, wantFilter: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc := gateServiceWithEngine(t, tc.yaml)
			gate := NewGate(svc)
			caller := Caller{AgentID: "a", Role: "r", TenantID: "acme"}
			static := Caller{Role: "gateway_read", TenantID: "acme"}
			ctx := WithAuthorizedRead(context.Background(), caller, Operation{Verb: VerbAggregate, Source: "hr", Table: "employees"})
			inner := Operation{Verb: VerbRead, Source: "hr", Table: "employees", Columns: []string{"dept", "salary"}}
			res, got := gate.CheckInner(ctx, inner, static)
			if !res.Allow || got.AgentID != "a" {
				t.Fatalf("allow=%v caller=%+v err=%v", res.Allow, got, res.Err)
			}
			d, ok, err := ResolveActiveDirectives(svc, got, EffectiveInnerOp(ctx, static, inner))
			if err != nil || !ok || containsFold(d.ColumnExclude, "salary") {
				t.Fatalf("aggregate directives must not exclude salary: %+v ok=%v err=%v", d, ok, err)
			}
			hasFilter := d.RowFilter.Root.Op != core.FilterOpUnspecified
			if hasFilter != tc.wantFilter {
				t.Fatalf("row filter present=%v, want %v", hasFilter, tc.wantFilter)
			}
			if tc.wantFilter && res.Decision.Outcome != OutcomeAllowWithRedaction {
				t.Fatalf("outcome = %v, want AllowWithRedaction", res.Decision.Outcome)
			}
		})
	}
}

func TestCheckInner_UnauthorizedLiftNeverAllowsAsGatewayRead(t *testing.T) {
	svc := gateServiceWithEngine(t, `schema_version: 1
agents:
  gateway_read:
    sources:
      hr:
        operations:
          - verb: aggregate
            tables: "*"
  r:
    sources:
      hr:
        operations:
          - verb: aggregate
            tables: [employees]
`)
	gate := NewGate(svc)
	static := Caller{AgentID: "data-gateway", Role: "gateway_read", TenantID: "acme"}
	agg := Operation{Verb: VerbAggregate, Source: "hr", Table: "employees"}
	inner := Operation{Verb: VerbRead, Source: "hr", Table: "employees"}
	ctxs := map[string]context.Context{
		"no authorization": context.Background(),
		"other tenant":     WithAuthorizedRead(context.Background(), Caller{AgentID: "a", Role: "r", TenantID: "globex"}, agg),
		"other table": WithAuthorizedRead(context.Background(), Caller{AgentID: "a", Role: "r", TenantID: "acme"},
			Operation{Verb: VerbAggregate, Source: "hr", Table: "payroll"}),
		"request caller only": WithRequestCaller(context.Background(), Caller{AgentID: "a", Role: "r", TenantID: "acme"}),
	}
	for name, ctx := range ctxs {
		t.Run(name, func(t *testing.T) {
			if EffectiveInnerOp(ctx, static, inner).Verb != VerbRead {
				t.Fatal("an unauthorized inner read was lifted to aggregate")
			}
			res, got := gate.CheckInner(ctx, inner, static)
			if res.Allow {
				t.Fatalf("inner read allowed as %+v via gateway_read's aggregate rule", got)
			}
		})
	}
}
