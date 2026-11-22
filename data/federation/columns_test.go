package federation

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type countingConsole struct {
	nopConsole
	submits atomic.Int32
}

func (c *countingConsole) Submit(ctx context.Context, s policy.ApprovalSubmission) (string, error) {
	c.submits.Add(1)
	return c.nopConsole.Submit(ctx, s)
}

type capturingAdapter struct {
	countingAdapter
	last atomic.Pointer[core.Query]
}

func (a *capturingAdapter) Stream(ctx context.Context, c core.Connection, q core.Query) (core.ResultStream, error) {
	a.last.Store(&q)
	return a.countingAdapter.Stream(ctx, c, q)
}

func colPolicy(rule string) string {
	return `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
` + rule + `
            approval_required:
              - "'salary' in op.columns"
`
}

const (
	noScope      = ""
	excludeSSN   = "            columns:\n              exclude: [ssn]"
	excludeSal   = "            columns:\n              exclude: [salary]"
	includeIDNam = "            columns:\n              include: [id, name]"
)

func colLeg(projection ...string) Leg {
	leg := testLeg()
	leg.Query.Projection = projection
	leg.Columns = []string{"id", "name", "salary", "ssn"}
	return leg
}

func runColLeg(t *testing.T, rule string, leg Leg) (*capturingAdapter, *countingConsole, error) {
	t.Helper()
	ad := &capturingAdapter{}
	console := &countingConsole{}
	gate, svc := buildGateConsole(t, colPolicy(rule), "acme", console)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := testDeps(&ad.countingAdapter)
	d.Adapter = ad
	d.Op = readOpFor("crm")
	_, err := executeLeg(context.Background(), g, testPrincipal, leg, d, 100)
	return ad, console, err
}

func wantMessage(t *testing.T, err error, code core.ErrorCode, msg string) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != code || ce.Message != msg {
		t.Fatalf("want %v %q, got %v", code, msg, err)
	}
}

func TestColumns_ApprovalRuleSeesTheColumnsTheReadReturns(t *testing.T) {
	cases := []struct {
		name string
		rule string
		leg  Leg
	}{
		{"named salary", noScope, colLeg("name", "salary")},
		{"empty projection", noScope, colLeg()},
		{"empty projection, exclude-only role", excludeSSN, colLeg()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ad, console, err := runColLeg(t, tc.rule, tc.leg)
			wantCode(t, err, core.APPROVAL_REQUIRED)
			if console.submits.Load() != 1 {
				t.Fatalf("submits = %d, want 1", console.submits.Load())
			}
			if ad.streamCalls.Load() != 0 {
				t.Fatal("an approval-gated read must not reach the backend")
			}
		})
	}
}

func TestColumns_EmptyProjectionExpandsToVisibleColumns(t *testing.T) {
	cases := []struct {
		name string
		rule string
		want []string
	}{
		{"salary excluded", excludeSal, []string{"id", "name", "ssn"}},
		{"include-scoped", includeIDNam, []string{"id", "name"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ad, console, err := runColLeg(t, tc.rule, colLeg())
			if err != nil {
				t.Fatalf("executeLeg: %v", err)
			}
			if console.submits.Load() != 0 {
				t.Fatal("no returned column needs approval")
			}
			if got := ad.last.Load().Projection; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("backend projection = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestColumns_UnknownColumnRefusedBeforeApproval(t *testing.T) {
	filtered := colLeg("name", "salary")
	filtered.Query.Filter = core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "nope",
		Values: []core.FilterValue{core.NewStringFilterValue("x")},
	}}
	cases := []struct {
		name string
		leg  Leg
	}{
		{"projection", colLeg("salary", "nope")},
		{"filter", filtered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ad, console, err := runColLeg(t, noScope, tc.leg)
			wantMessage(t, err, core.INVALID_QUERY, "unknown_column:nope")
			if console.submits.Load() != 0 || ad.streamCalls.Load() != 0 {
				t.Fatal("an unknown column must fail before approval and the backend")
			}
		})
	}
}

func TestColumns_HiddenAndNonexistentAreIndistinguishable(t *testing.T) {
	for _, rule := range []string{excludeSal, includeIDNam} {
		_, c1, hidden := runColLeg(t, rule, colLeg("name", "salary"))
		_, c2, missing := runColLeg(t, rule, colLeg("name", "wage"))
		wantMessage(t, hidden, core.INVALID_QUERY, "unknown_column:salary")
		wantMessage(t, missing, core.INVALID_QUERY, "unknown_column:wage")
		if c1.submits.Load() != 0 || c2.submits.Load() != 0 {
			t.Fatal("neither request may open an approval case")
		}
	}
}

func TestColumns_NoCatalogColumnsFailsClosedForColumnRules(t *testing.T) {
	leg := colLeg()
	leg.Columns = nil
	_, console, err := runColLeg(t, noScope, leg)
	wantMessage(t, err, core.INVALID_QUERY, "projection_required")
	if console.submits.Load() != 0 {
		t.Fatal("must refuse before approval")
	}

	leg.Query.Projection = []string{"salary"}
	_, _, err = runColLeg(t, noScope, leg)
	wantCode(t, err, core.APPROVAL_REQUIRED)
}

func TestColumns_NoCatalogColumnsRefusesFilterOnWithheldColumn(t *testing.T) {
	for _, tc := range []struct{ rule, field string }{{excludeSSN, "ssn"}, {excludeSSN, "SSN"}, {includeIDNam, "ssn"}} {
		leg := colLeg("id")
		leg.Columns = nil
		leg.Query.Filter = eqFilter(tc.field, core.NewStringFilterValue("123-45-6789"))
		ad, _, err := runColLeg(t, tc.rule, leg)
		wantMessage(t, err, core.INVALID_QUERY, "unknown_column:"+tc.field)
		if ad.last.Load() != nil {
			t.Fatal("the backend must never see the filter")
		}
	}
	leg := colLeg("id")
	leg.Columns = nil
	leg.Query.Filter = eqFilter("name", core.NewStringFilterValue("x"))
	if _, _, err := runColLeg(t, excludeSSN, leg); err != nil {
		t.Fatalf("a filter on a visible column must pass: %v", err)
	}
}

func TestColumns_RequestedColumnMatchIgnoresCase(t *testing.T) {
	if _, _, err := runColLeg(t, excludeSal, colLeg("NAME", "Id")); err != nil {
		t.Fatalf("case-only difference must not be unknown_column: %v", err)
	}
}
