package federation

import (
	"context"
	"errors"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

const floorSvc = "effects-svc"

func queryFloorBounds() Bounds {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, floorSvc)
	b.A2AQueryFloor = true
	return b
}

func aboveFloorQuery() FederatedQuery {
	return FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
		Limit:   10,
	}
}

func belowFloorQuery() FederatedQuery {
	return FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id"}}},
		Limit:   10,
	}
}

func TestQuery_AboveFloorAgentReceivesAWireAndZeroRows(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	res, err := fx.f.Query(context.Background(), agentPrincipal("agent-1", "crm"), aboveFloorQuery())
	if err != nil {
		t.Fatalf("a floored read is not an error: %v", err)
	}
	if res.ParcelWire == "" {
		t.Fatal("an above-floor agent read must return a parcel wire")
	}
	if res.Records != nil {
		t.Fatalf("a floored read must carry no records, got %d", len(res.Records))
	}
	if res.RowCount != 0 {
		t.Fatalf("RowCount = %d, want 0", res.RowCount)
	}
}

func TestQuery_TheFlooredWireIsGenuinelySpendable(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	holder := agentPrincipal("agent-1", "crm")
	ctx := context.Background()

	res, err := fx.f.Query(ctx, holder, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ParcelWire == "" {
		t.Fatal("no wire to spend")
	}
	if _, oerr := fx.f.Open(ctx, holder, res.ParcelWire); oerr == nil {
		t.Fatal("the flooring agent must not be able to open its own floored wire")
	}
	svcWire, err := fx.f.Delegate(ctx, holder, []string{res.ParcelWire}, floorSvc)
	if err != nil {
		t.Fatalf("Delegate to the service: %v", err)
	}
	opened, err := fx.f.Spend(ctx, agentPrincipal(floorSvc, "crm", "hr"), SpendRequest{
		Wire: svcWire, Redeemer: "agent-1", Scope: []string{"crm"},
		Source: "crm", Table: "contacts",
	})
	if err != nil {
		t.Fatalf("the service must be able to redeem the floored wire: %v", err)
	}
	if opened.RowCount == 0 {
		t.Fatal("the floored wire spent to zero rows: it names no real read")
	}
}

func TestQuery_BelowFloorAgentStillReceivesRows(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	res, err := fx.f.Query(context.Background(), agentPrincipal("agent-1", "crm"), belowFloorQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ParcelWire != "" {
		t.Fatal("a below-floor read must return rows, not a wire")
	}
	if res.RowCount == 0 {
		t.Fatal("a below-floor read must return the rows")
	}
}

func wideFloorCatalog(t *testing.T) *catalog.UnifiedCatalog {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	for _, s := range []string{"crm", "hr"} {
		if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: s, AuthState: registry.AuthStateOK}); err != nil {
			t.Fatal(err)
		}
	}
	restricted := &core.Annotation{Sensitivity: core.SensitivityRestricted}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{
				{Name: "id"}, {Name: "dept"}, {Name: "region"},
				{Name: "name", Annotation: restricted},
			}},
		}},
		"hr": {SourceID: "hr", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}}},
		}},
	}}
	return catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
}

func TestQuery_OneAboveFloorColumnFloorsTheWholeQuery(t *testing.T) {
	b := queryFloorBounds()
	fx := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	cat := wideFloorCatalog(t)
	fx.f.cat = cat
	fx.f.planner = NewPlanner(cat, b)
	caller := agentPrincipal("agent-1", "crm")
	ctx := context.Background()

	mild := FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id", "dept", "region"}}},
		Limit:   10,
	}
	if res, err := fx.f.Query(ctx, caller, mild); err != nil || res.ParcelWire != "" {
		t.Fatalf("fixture assumption broken: three below-floor columns must return rows, got wire=%q err=%v", res.ParcelWire, err)
	}

	wide := mild
	wide.Targets = []Target{{Source: "crm", Object: "contacts", Fields: []string{"id", "dept", "region", "name"}}}
	res, err := fx.f.Query(ctx, caller, wide)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ParcelWire == "" {
		t.Fatal("one above-floor column must floor the WHOLE query, not be dropped from it")
	}
	if res.RowCount != 0 || res.Records != nil {
		t.Fatalf("a floored query must return no rows at all, got %d", res.RowCount)
	}
}

func TestQuery_JoinKeyAboveFloorFloorsABelowFloorProjection(t *testing.T) {
	b := queryFloorBounds()
	fx := linkFloorFixture(t, b, &core.Annotation{Sensitivity: core.SensitivityRestricted}, nil,
		catalog.EntityLink{
			Name: "crm-hr", LeftSource: "crm", LeftField: "name",
			RightSource: "hr", RightField: "name",
		})
	caller := agentPrincipal("agent-1", "crm", "hr")
	ctx := context.Background()

	q := FederatedQuery{
		Targets: []Target{
			{Source: "crm", Object: "contacts", Fields: []string{"id"}},
			{Source: "hr", Object: "contacts", Fields: []string{"id"}},
		},
		Limit: 10,
	}
	if res, err := fx.f.Query(ctx, caller, q); err != nil || res.ParcelWire != "" {
		t.Fatalf("fixture assumption broken: the projection alone must be below the floor, got wire=%q err=%v", res.ParcelWire, err)
	}

	joined := q
	joined.Links = []LinkRef{{Name: "crm-hr"}}
	res, err := fx.f.Query(ctx, caller, joined)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ParcelWire == "" {
		t.Fatal("a join on an above-floor field must floor a below-floor projection")
	}
}

func TestQuery_OperatorPrincipalIsNotFloored(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	ctx := context.Background()

	agentRes, err := fx.f.Query(ctx, agentPrincipal("agent-1", "crm"), aboveFloorQuery())
	if err != nil {
		t.Fatalf("agent Query: %v", err)
	}
	if agentRes.ParcelWire == "" {
		t.Fatal("control broken: this data must floor an agent, or the operator half proves nothing")
	}

	op := agent.Principal{Tenant: "acme", Scope: agent.Scope{All: true}}
	if op.IsAgent() {
		t.Fatal("fixture assumption broken: the operator posture must not be an agent")
	}
	opRes, err := fx.f.Query(ctx, op, aboveFloorQuery())
	if err != nil {
		t.Fatalf("operator Query: %v", err)
	}
	if opRes.ParcelWire != "" {
		t.Fatal("an operator must not be floored on the direct read path")
	}
	if opRes.RowCount == 0 {
		t.Fatal("the operator must get the rows")
	}
}

func TestQuery_ServiceIdentityIsRefusedBeforeTheFloor(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	_, err := fx.f.Query(context.Background(), agentPrincipal(floorSvc, "crm"), aboveFloorQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}
	if ce.Message != "federation: service identity may not read directly" {
		t.Fatalf("the service must get its own refusal, not the floor's %q: got %q", parcelFloorMessage, ce.Message)
	}
}

func TestQuery_FloorOffIsUnchanged(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*Bounds)
		wantRow bool
	}{
		{"A2A on, query floor off", func(b *Bounds) { b.A2AQueryFloor = false }, true},
		{"A2A off entirely", func(b *Bounds) { b.A2AEnabled = false }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := queryFloorBounds()
			tc.mutate(&b)
			fx := floorFixture(t, core.SensitivityRestricted, b)
			res, err := fx.f.Query(context.Background(), agentPrincipal("agent-1", "crm"), aboveFloorQuery())
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if res.ParcelWire != "" {
				t.Fatal("the floor must be inert: an above-floor read returns rows")
			}
			if res.RowCount == 0 {
				t.Fatal("want the rows")
			}
		})
	}
}

func TestQuery_FlooredReadNeverServesAWarmCacheEntry(t *testing.T) {
	b := queryFloorBounds()
	b.A2AQueryFloor = false
	fx := floorFixture(t, core.SensitivityRestricted, b)
	c, err := cache.New(64, time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	WithCache(c)(fx.f)
	caller := agentPrincipal("agent-1", "crm")
	ctx := context.Background()

	warm, err := fx.f.Query(ctx, caller, aboveFloorQuery())
	if err != nil {
		t.Fatalf("priming read: %v", err)
	}
	if warm.RowCount < 2 {
		t.Fatalf("the fixture must return at least 2 rows to leave room for a distinguishable poison, got %d", warm.RowCount)
	}

	key, kerr := fx.f.queryKey(ctx, caller, aboveFloorQuery(), "")
	if kerr != nil {
		t.Fatalf("queryKey: %v", kerr)
	}
	v, ok := c.Get(key)
	if !ok {
		t.Fatal("the priming read filled no cache entry")
	}
	poisoned := v.(flightResult)
	poisoned.recs = poisoned.recs[:1]
	c.Put(key, poisoned)
	served, err := fx.f.Query(ctx, caller, aboveFloorQuery())
	if err != nil {
		t.Fatalf("second unfloored read: %v", err)
	}
	if served.RowCount != 1 {
		t.Fatalf("the second unfloored read was not cache-served: RowCount = %d, want the poisoned 1", served.RowCount)
	}

	fx.f.bounds.A2AQueryFloor = true
	res, err := fx.f.Query(ctx, caller, aboveFloorQuery())
	if err != nil {
		t.Fatalf("floored read: %v", err)
	}
	if res.ParcelWire == "" {
		t.Fatalf("the warm entry was served for a floored read: %d rows came back", res.RowCount)
	}
}

func TestQuery_CatalogFailureRefusesRatherThanFlooringOrServing(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	fx.f.cat = catalog.NewUnifiedCatalog(nil, nil, nil)

	res, err := fx.f.Query(context.Background(), agentPrincipal("agent-1", "crm"), aboveFloorQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED || ce.Message != parcelFloorMessage {
		t.Fatalf("want PERMISSION_DENIED %q, got %v", parcelFloorMessage, err)
	}
	if res.ParcelWire != "" || res.RowCount != 0 {
		t.Fatalf("a refusal must carry neither a wire nor rows: %+v", res)
	}
}

func TestQuery_FlooredReadCostsTheSameAdmissionAsAnExplicitIssue(t *testing.T) {
	caller := agentPrincipal("agent-1", "crm")
	for _, tc := range []struct {
		name string
		call func(f *Federator) error
	}{
		{"explicit Issue", func(f *Federator) error {
			_, err := f.Issue(context.Background(), caller, aboveFloorQuery())
			return err
		}},
		{"floored Query", func(f *Federator) error {
			_, err := f.Query(context.Background(), caller, aboveFloorQuery())
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
			adm := admissionRPM(t, 2)
			fx.f.gov.Admission = adm

			if err := tc.call(fx.f); err != nil {
				t.Fatalf("under a 2 RPM ceiling this must succeed: %v", err)
			}
			if err := adm.AdmitAgent(caller); err == nil {
				t.Fatal("both slots must be consumed: the parcel layer and the governed read")
			}
		})
	}
}

func TestQueryFloorApplies_ClassifiesBothJoinArms(t *testing.T) {
	link := catalog.EntityLink{Name: "crm-hr", LeftSource: "crm", LeftField: "name",
		RightSource: "hr", RightField: "name"}
	targets := []Target{
		{Source: "crm", Object: "contacts", Fields: []string{"id"}},
		{Source: "hr", Object: "contacts", Fields: []string{"id"}},
	}
	arms := []struct {
		name string
		q    FederatedQuery
	}{
		{"named links", FederatedQuery{Targets: targets, Links: []LinkRef{{Name: "crm-hr"}}, Limit: 10}},
		{"resolved links", FederatedQuery{Targets: targets, ResolvedLinks: []catalog.EntityLink{link}, Limit: 10}},
	}
	for _, tier := range []struct {
		name string
		ann  *core.Annotation
		want bool
	}{
		{"join key above the floor", &core.Annotation{Sensitivity: core.SensitivityRestricted}, true},
		{"join key below it", nil, false},
	} {
		for _, arm := range arms {
			t.Run(tier.name+"/"+arm.name, func(t *testing.T) {
				fx := linkFloorFixture(t, queryFloorBounds(), tier.ann, nil, link)
				floored, err := fx.f.queryFloorApplies(context.Background(),
					agentPrincipal("agent-1", "crm", "hr"), arm.q)
				if err != nil {
					t.Fatalf("queryFloorApplies: %v", err)
				}
				if floored != tier.want {
					t.Fatalf("floored = %v, want %v — the join key is the only element above the floor and neither arm may miss it", floored, tier.want)
				}
			})
		}
	}
}

func TestQuery_FilteringOnAnAboveFloorColumnIsFloored(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	caller := agentPrincipal("agent-1", "crm")
	ctx := context.Background()

	mild := FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id"},
			Predicates: eq("id", "1")}},
		Limit: 10,
	}
	if res, err := fx.f.Query(ctx, caller, mild); err != nil || res.ParcelWire != "" {
		t.Fatalf("a below-floor predicate must still return rows, got wire=%q err=%v", res.ParcelWire, err)
	}

	hostile := FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id"},
			Predicates: eq("name", "alice")}},
		Limit: 10,
	}
	res, err := fx.f.Query(ctx, caller, hostile)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ParcelWire == "" {
		t.Fatalf("EXFILTRATION: filtering on a RESTRICTED column returned %d rows and no wire — "+
			"row presence discloses the column the floor exists to hide", res.RowCount)
	}
	if res.RowCount != 0 || res.Records != nil {
		t.Fatalf("a floored read must carry no rows, got %d", res.RowCount)
	}
}

func TestQueryFloor_NilCatalogRefusesOnBothArms(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	fx.f.cat = nil
	p := agentPrincipal("agent-1", "crm", "hr")

	linked := FederatedQuery{
		Targets: []Target{
			{Source: "crm", Object: "contacts", Fields: []string{"name"}},
			{Source: "hr", Object: "people", Fields: []string{"crm_id"}},
		},
		Links: []LinkRef{{Name: "customer"}},
	}
	_, lerr := fx.f.Query(context.Background(), p, linked)
	wantCode(t, lerr, core.PERMISSION_DENIED)

	_, terr := fx.f.Query(context.Background(), p, aboveFloorQuery())
	wantCode(t, terr, core.PERMISSION_DENIED)
	if lerr.Error() != terr.Error() {
		t.Fatalf("the two arms refuse differently: %q vs %q", lerr, terr)
	}
}
