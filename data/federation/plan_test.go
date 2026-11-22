package federation

import (
	"context"
	"errors"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

func eq(field, value string) core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{core.NewStringFilterValue(value)},
	}}
}

func gt(field, value string) core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpGt, Field: field, Values: []core.FilterValue{core.NewStringFilterValue(value)},
	}}
}

type planStubSchemas struct {
	schemas map[string]core.Schema
}

func (s *planStubSchemas) Schema(_ context.Context, _, source string) (core.Schema, error) {
	sc, ok := s.schemas[source]
	if !ok {
		return core.Schema{}, core.New(core.SCHEMA_NOT_FOUND, "stub: unknown source")
	}
	return sc, nil
}

func newTestPlannerWithBounds(t *testing.T, b Bounds) *Planner {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK, RateCeilingPerMin: 700}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "gcalendar", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{
			{Name: "tickets", Kind: "table", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}}},
		}},
		"gcalendar": {SourceID: "gcalendar", Objects: []core.SchemaObject{
			{Name: "events", Kind: "table", Columns: []core.SchemaColumn{{Name: "start"}, {Name: "cust_id"}}},
		}},
	}}
	links := catalog.NewInMemoryEntityLinks()
	if err := links.Put("acme", catalog.EntityLink{Name: "customer", LeftSource: "zendesk", LeftField: "cust_id", RightSource: "gcalendar", RightField: "cust_id"}); err != nil {
		t.Fatal(err)
	}
	return NewPlanner(catalog.NewUnifiedCatalog(reg, src, links), b)
}

func newTestPlanner(t *testing.T) *Planner {
	t.Helper()
	return newTestPlannerWithBounds(t, DefaultBounds())
}

func TestPlan_TwoLegsResolvedAndNarrowed(t *testing.T) {
	p := newTestPlanner(t)
	pl, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{
			{Source: "zendesk", Object: "tickets", Predicates: eq("status", "open")},
			{Source: "gcalendar", Object: "events", Predicates: gt("start", "2026-06-23")},
		},
		Links: []LinkRef{{Name: "customer"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(pl.Legs) != 2 || len(pl.Links) != 1 || pl.Links[0].LeftField != "cust_id" {
		t.Fatalf("plan mis-shaped: %+v", pl)
	}
	for _, leg := range pl.Legs {
		if leg.Query.Filter.Root.Op == core.FilterOpUnspecified {
			t.Fatalf("known-field predicate must be pushed into leg %s", leg.Source)
		}
		if len(leg.Residual) != 0 {
			t.Fatalf("no residual expected for leg %s, got %+v", leg.Source, leg.Residual)
		}
		if len(leg.Columns) != 2 || leg.Columns[1] != "cust_id" {
			t.Fatalf("leg %s must carry its catalog columns, got %v", leg.Source, leg.Columns)
		}
		if leg.Query.Limit <= 0 || leg.Query.Limit > DefaultBounds().MaxRowsPerLeg {
			t.Fatalf("leg limit must be bounded, got %d", leg.Query.Limit)
		}
	}
	if pl.Limit <= 0 || pl.Limit > DefaultBounds().MaxJoinedRows {
		t.Fatalf("plan limit must be bounded, got %d", pl.Limit)
	}
}

func TestPlan_OverBroadFanOutFailsClosed(t *testing.T) {
	p := newTestPlannerWithBounds(t, Bounds{MaxSources: 1, MaxRowsPerLeg: 50000, MaxJoinedRows: 100000})
	_, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}, {Source: "gcalendar", Object: "events"}}})
	if err == nil {
		t.Fatal("fan-out over MaxSources MUST be denied, not melted")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", err)
	}
}

func TestPlan_UnknownSourceFailsClosed(t *testing.T) {
	p := newTestPlanner(t)
	_, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{Targets: []Target{{Source: "nope", Object: "tickets"}}})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("unknown source: want SCHEMA_NOT_FOUND, got %v", err)
	}
}

func TestPlan_UnknownLinkFailsClosed(t *testing.T) {
	p := newTestPlanner(t)
	_, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}, {Source: "gcalendar", Object: "events"}},
		Links:   []LinkRef{{Name: "no-such-link"}},
	})
	if err == nil {
		t.Fatal("unresolvable LinkRef MUST be denied")
	}
}

func TestPlan_LinkSourceOutsidePlanFailsClosed(t *testing.T) {
	p := newTestPlanner(t)
	_, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}},
		Links:   []LinkRef{{Name: "customer"}},
	})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY for link outside plan, got %v", err)
	}
}

func TestPlan_ResolvedLinkIsCarriedWithoutACatalogLookup(t *testing.T) {
	p := newTestPlanner(t)
	pl, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}, {Source: "gcalendar", Object: "events"}},
		ResolvedLinks: []catalog.EntityLink{{
			Name: "not-in-this-catalog", LeftSource: "zendesk", LeftField: "id",
			RightSource: "gcalendar", RightField: "other_id",
		}},
	})
	if err != nil {
		t.Fatalf("a resolved link must not be re-resolved through the catalog: %v", err)
	}
	if len(pl.Links) != 1 {
		t.Fatalf("want 1 resolved link on the plan, got %d: %+v", len(pl.Links), pl.Links)
	}
	got := pl.Links[0]
	if got.LeftSource != "zendesk" || got.LeftField != "id" ||
		got.RightSource != "gcalendar" || got.RightField != "other_id" {
		t.Fatalf("resolved link altered on the way to the plan: %+v", got)
	}
}

func TestPlan_RefusesAQueryCarryingBothNamedAndResolvedLinks(t *testing.T) {
	p := newTestPlanner(t)
	_, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}, {Source: "gcalendar", Object: "events"}},
		Links:   []LinkRef{{Name: "customer"}},
		ResolvedLinks: []catalog.EntityLink{{
			Name: "customer", LeftSource: "zendesk", LeftField: "cust_id",
			RightSource: "gcalendar", RightField: "cust_id",
		}},
	})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", err)
	}
	if !strings.Contains(ce.Message, "both named and resolved links") {
		t.Fatalf("message must name this refusal, got %q", ce.Message)
	}
}

func TestPlan_ResolvedLinkOutsideThePlanRefuses(t *testing.T) {
	p := newTestPlanner(t)
	_, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}},
		ResolvedLinks: []catalog.EntityLink{{
			Name: "customer", LeftSource: "zendesk", LeftField: "cust_id",
			RightSource: "gcalendar", RightField: "cust_id",
		}},
	})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY for a resolved link outside the plan, got %v", err)
	}
}

func TestPlan_ResidualForForeignField(t *testing.T) {
	p := newTestPlanner(t)
	pl, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{
			Source: "zendesk", Object: "tickets",
			Predicates: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
				eq("status", "open").Root,
				gt("meeting_date", "2026-06-23").Root,
			}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	leg := pl.Legs[0]
	if leg.Query.Filter.Root.Field != "status" {
		t.Fatalf("want pushed status predicate, got %+v", leg.Query.Filter.Root)
	}
	if len(leg.Residual) != 1 || leg.Residual[0].Field != "meeting_date" {
		t.Fatalf("want meeting_date residual, got %+v", leg.Residual)
	}
}

func TestPlan_LimitClamping(t *testing.T) {
	small := Bounds{MaxSources: 8, MaxRowsPerLeg: 100, MaxJoinedRows: 200}
	for _, tc := range []struct {
		name              string
		queryLimit        int
		wantLeg, wantPlan int
	}{
		{"unset limit clamps to bounds", 0, 100, 200},
		{"negative limit clamps to bounds", -5, 100, 200},
		{"small limit honored", 50, 50, 50},
		{"oversized limit clamps to bounds", 10000, 100, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlannerWithBounds(t, small)
			pl, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
				Targets: []Target{{Source: "zendesk", Object: "tickets", Predicates: eq("status", "open")}},
				Limit:   tc.queryLimit,
			})
			if err != nil {
				t.Fatal(err)
			}
			if pl.Legs[0].Query.Limit != tc.wantLeg {
				t.Fatalf("leg limit: want %d, got %d", tc.wantLeg, pl.Legs[0].Query.Limit)
			}
			if pl.Limit != tc.wantPlan {
				t.Fatalf("plan limit: want %d, got %d", tc.wantPlan, pl.Limit)
			}
		})
	}
}

func TestPlan_FailsClosedOnGuards(t *testing.T) {
	valid := FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}}
	for _, tc := range []struct {
		name string
		p    *Planner
		ten  string
		q    FederatedQuery
	}{
		{"nil catalog", NewPlanner(nil, DefaultBounds()), "acme", valid},
		{"zero bounds", newTestPlannerWithBounds(t, Bounds{}), "acme", valid},
		{"partial bounds", newTestPlannerWithBounds(t, Bounds{MaxSources: 8}), "acme", valid},
		{"empty tenant", newTestPlanner(t), "", valid},
		{"no targets", newTestPlanner(t), "acme", FederatedQuery{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.p.Plan(context.Background(), tc.ten, agent.Scope{All: true}, tc.q); err == nil {
				t.Fatal("MUST fail closed")
			}
		})
	}
}

func TestDefaultBounds(t *testing.T) {
	b := DefaultBounds()
	if b.MaxSources != 8 || b.MaxRowsPerLeg != 50000 || b.MaxJoinedRows != 100000 {
		t.Fatalf("unexpected defaults: %+v", b)
	}
}

func TestPlan_CollectionLegCarriesNoColumns(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "mongo", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"mongo": {SourceID: "mongo", Objects: []core.SchemaObject{
			{Name: "users", Kind: "collection", Columns: []core.SchemaColumn{{Name: "name"}}},
		}},
	}}
	p := NewPlanner(catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks()), DefaultBounds())
	pl, err := p.Plan(context.Background(), "acme", agent.Scope{All: true}, FederatedQuery{
		Targets: []Target{{Source: "mongo", Object: "users"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(pl.Legs) != 1 || pl.Legs[0].Columns != nil {
		t.Fatalf("collection leg must carry no columns, got %+v", pl.Legs)
	}
}
