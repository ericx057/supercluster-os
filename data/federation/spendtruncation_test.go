package federation

import (
	"context"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

func spendCeilingBounds(maxRowsPerLeg int) Bounds {
	b := DefaultBounds()
	b.MaxRowsPerLeg = maxRowsPerLeg
	return b
}

func TestSpend_AllowsAReadThatDidNotFillTheCeiling(t *testing.T) {
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, spendCeilingBounds(5))
	wire := delegated(t, pf, "agent-1", crmQuery())

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err != nil {
		t.Fatalf("a read that did not fill the ceiling must spend: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("RowCount = %d, want 2", res.RowCount)
	}
}

func TestSpend_RefusesASealedLimitBelowTheOperatorCeiling(t *testing.T) {
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, spendCeilingBounds(5))
	q := crmQuery()
	q.Limit = 3
	wire := delegated(t, pf, "agent-1", q)

	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	if err.Error() != "PERMISSION_DENIED: "+spendLimitBelowCeilingMessage {
		t.Fatalf("the refusal must name the sealed-limit check, got %q", err.Error())
	}
}

func TestSpend_TheOutcomeTransitionIsTheOperatorCeilingNotTheRowCount(t *testing.T) {
	const rows, ceiling = 2, 5
	for _, tc := range []struct {
		limit       int
		wantRefused bool
	}{
		{limit: 3, wantRefused: true},
		{limit: 4, wantRefused: true},
		{limit: ceiling, wantRefused: false},
		{limit: ceiling + 1, wantRefused: false},
		{limit: 0, wantRefused: false},
	} {
		pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, spendCeilingBounds(ceiling))
		q := crmQuery()
		q.Limit = tc.limit
		wire := delegated(t, pf, "agent-1", q)

		res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
		if tc.wantRefused {
			if err == nil {
				t.Fatalf("limit=%d: spent, so the flip between limits reveals the row count", tc.limit)
			}
			wantCode(t, err, core.PERMISSION_DENIED)
			continue
		}
		if err != nil {
			t.Fatalf("limit=%d: %v", tc.limit, err)
		}
		if res.RowCount != rows {
			t.Fatalf("limit=%d: RowCount = %d, want %d", tc.limit, res.RowCount, rows)
		}
	}
}

func residualOneRow() core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op:       core.FilterOpOr,
		Children: []core.FilterNode{eq("name", "alice").Root, eq("__absent", "x").Root},
	}}
}

func TestSpend_AResidualPredicateDoesNotHideTruncation(t *testing.T) {
	pf := residualFixture(t, spendCeilingBounds(2))
	q := crmQuery()
	q.Targets[0].Predicates = residualOneRow()
	wire := delegated(t, pf, "agent-1", q)

	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	if err.Error() != "PERMISSION_DENIED: "+parcelFloorMessage {
		t.Fatalf("the refusal must be the uniform one, got %q", err.Error())
	}
}

func TestSpend_AResidualPredicateStillSpendsWhenTheLegDidNotFill(t *testing.T) {
	pf := residualFixture(t, spendCeilingBounds(5))
	q := crmQuery()
	q.Targets[0].Predicates = residualOneRow()
	wire := delegated(t, pf, "agent-1", q)

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err != nil {
		t.Fatalf("a filtered read under an unfilled ceiling must spend: %v", err)
	}
	if res.RowCount != 1 {
		t.Fatalf("RowCount = %d, want 1", res.RowCount)
	}
}

func TestOpen_IsNotSubjectToTheSpendCeilingRules(t *testing.T) {
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, spendCeilingBounds(2))
	holder := agentPrincipal("agent-1", "crm", "hr")
	q := crmQuery()
	q.Limit = 2
	wire, err := pf.f.Issue(context.Background(), holder, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := pf.f.Open(context.Background(), holder, wire); err != nil {
		t.Fatalf("Open must be unaffected by the spend ceiling rules: %v", err)
	}
}

func residualFixture(t *testing.T, b Bounds) parcelFixture {
	t.Helper()
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "crm", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{{Name: "contacts", Kind: "table"}}},
	}}
	pf.f.planner = NewPlanner(catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks()), b)
	return pf
}
