package federation

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/parcel"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

func annotatedParcelCatalog(t *testing.T, tier core.Sensitivity) *catalog.UnifiedCatalog {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	for _, s := range []string{"crm", "hr"} {
		if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: s, AuthState: registry.AuthStateOK}); err != nil {
			t.Fatal(err)
		}
	}
	ann := &core.Annotation{Sensitivity: tier}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{
				{Name: "id"}, {Name: "name", Annotation: ann},
			}},
		}},
		"hr": {SourceID: "hr", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}}},
		}},
	}}
	return catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
}

func a2aBounds(floor, unannotated core.Sensitivity, serviceID string) Bounds {
	b := DefaultBounds()
	b.A2AEnabled = true
	b.A2AOpenFloor = floor
	b.A2AUnannotated = unannotated
	b.A2AServiceAgentID = serviceID
	b.A2AServiceSources = map[string][]string{"acme": {"crm", "hr"}}
	return b
}

func floorFixture(t *testing.T, tier core.Sensitivity, b Bounds) parcelFixture {
	t.Helper()
	fx := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	cat := annotatedParcelCatalog(t, tier)
	fx.f.cat = cat
	fx.f.planner = NewPlanner(cat, b)
	return fx
}

func TestOpenFloor_AgentRefusedServicePermitted_SameParcel(t *testing.T) {
	const serviceID = "effects-svc"
	fx := floorFixture(t, core.SensitivityRestricted,
		a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, serviceID))

	holder := agentPrincipal("agent-1", "crm")
	wire, err := fx.f.Issue(context.Background(), holder, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}

	if _, err := fx.f.Open(context.Background(), holder, wire); err == nil {
		t.Fatal("agent bearer opened a parcel above the floor: containment claim is false")
	}

	svcP := agentPrincipal(serviceID, "crm")
	svcReq := SpendRequest{Wire: wire, Redeemer: "agent-1", Scope: []string{"crm"},
		Source: "crm", Table: "contacts"}
	if _, err := fx.f.Spend(context.Background(), svcP, svcReq); err == nil {
		t.Fatal("service spent a parcel it does not bear")
	}

	svcWire, err := fx.f.Delegate(context.Background(), holder, []string{wire}, serviceID)
	if err != nil {
		t.Fatalf("delegate to the service: %v", err)
	}
	svcReq.Wire = svcWire
	if _, err := fx.f.Spend(context.Background(), svcP, svcReq); err != nil {
		t.Fatalf("service must be exempt from the floor, got %v", err)
	}
}

func TestOpenFloor_ServiceMayNotOpenAnything(t *testing.T) {
	const serviceID = "effects-svc"
	for _, tc := range []struct {
		name string
		tier core.Sensitivity
	}{
		{"above the floor", core.SensitivityRestricted},
		{"below the floor", core.SensitivityInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := floorFixture(t, tc.tier,
				a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, serviceID))
			holder := agentPrincipal("agent-1", "crm")
			wire, err := fx.f.Issue(context.Background(), holder, FederatedQuery{
				Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
			})
			if err != nil {
				t.Fatalf("issue: %v", err)
			}
			svcWire, err := fx.f.Handoff(context.Background(), holder, []string{wire}, serviceID)
			if err != nil {
				t.Fatalf("handoff to the service: %v", err)
			}
			_, oerr := fx.f.Open(context.Background(), agentPrincipal(serviceID, "crm"), svcWire)
			wantCode(t, oerr, core.PERMISSION_DENIED)
			if tc.tier == core.SensitivityInternal {
				if _, err := fx.f.Open(context.Background(), holder, wire); err != nil {
					t.Fatalf("a below-floor holder must still open its own wire: %v", err)
				}
			}
		})
	}
}

func TestOpenFloor_BelowFloorStillOpens(t *testing.T) {
	fx := floorFixture(t, core.SensitivityInternal,
		a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc"))
	p := agentPrincipal("agent-1", "crm")
	wire, err := fx.f.Issue(context.Background(), p, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	if _, err := fx.f.Open(context.Background(), p, wire); err != nil {
		t.Fatalf("INTERNAL is below a CONFIDENTIAL floor and must open, got %v", err)
	}
}

func TestOpenFloor_DisabledIgnoresTheFloorEntirely(t *testing.T) {
	b := a2aBounds(core.SensitivityPublic, core.SensitivityRestricted, "")
	b.A2AEnabled = false
	fx := floorFixture(t, core.SensitivityRestricted, b)
	p := agentPrincipal("agent-1", "crm")
	wire, err := fx.f.Issue(context.Background(), p, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	if _, err := fx.f.Open(context.Background(), p, wire); err != nil {
		t.Fatalf("A2A disabled must not enforce any floor, got %v", err)
	}
}

func TestOpenFloor_UnannotatedTierIsEnforced(t *testing.T) {
	fx := floorFixture(t, core.SensitivityPublic,
		a2aBounds(core.SensitivityConfidential, core.SensitivityConfidential, "effects-svc"))
	p := agentPrincipal("agent-1", "hr")
	wire, err := fx.f.Issue(context.Background(), p, FederatedQuery{
		Targets: []Target{{Source: "hr", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	if _, err := fx.f.Open(context.Background(), p, wire); err == nil {
		t.Fatal("unlabelled data at the configured unannotated tier must be refused")
	}
}

func TestOpenFloor_DenialNamesNothing(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted,
		a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc"))
	p := agentPrincipal("agent-1", "crm")
	wire, err := fx.f.Issue(context.Background(), p, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	_, err = fx.f.Open(context.Background(), p, wire)
	if err == nil {
		t.Fatal("want refusal")
	}
	msg := err.Error()
	for _, leak := range []string{"crm", "contacts", "name", "RESTRICTED", "restricted", "CONFIDENTIAL", "sensitiv", "floor"} {
		if strings.Contains(msg, leak) {
			t.Errorf("floor denial leaks %q: %s", leak, msg)
		}
	}
	if msg != core.New(core.PERMISSION_DENIED, parcelFloorMessage).Error() {
		t.Errorf("floor denial must be byte-identical to the bearer refusal, got %q", msg)
	}
}

func TestOpenFloor_ExemptionKeysOnCallerNotOnTheParcel(t *testing.T) {
	const serviceID = "effects-svc"
	fx := floorFixture(t, core.SensitivityRestricted,
		a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, serviceID))

	holder := agentPrincipal("agent-2", "crm")
	parent, err := fx.f.Issue(context.Background(), holder, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}},
	})
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	svcWire, err := fx.f.Handoff(context.Background(), holder, []string{parent}, serviceID)
	if err != nil {
		t.Fatalf("handoff to the service: %v", err)
	}
	if _, err := fx.f.Open(context.Background(), agentPrincipal("agent-1", "crm"), svcWire); err == nil {
		t.Fatal("an agent presenting a service-bearer wire must not inherit the exemption")
	}
}

func TestOpenFloor_UnknownSourceRefuses(t *testing.T) {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := floorFixture(t, core.SensitivityRestricted, b)
	err := fx.f.checkOpenFloor(context.Background(), agentPrincipal("agent-1", "crm"),
		floorParcel("nosuchsource"))
	if err == nil {
		t.Fatal("an access naming a source outside the tenant catalog must refuse")
	}
}

func TestOpenFloor_NilCatalogRefuses(t *testing.T) {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := floorFixture(t, core.SensitivityRestricted, b)
	fx.f.cat = nil
	err := fx.f.checkOpenFloor(context.Background(), agentPrincipal("agent-1", "crm"),
		floorParcel("crm"))
	if err == nil {
		t.Fatal("an unevaluatable floor must refuse, not pass")
	}
}

func floorParcel(source string) parcel.Parcel {
	return parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1", Hop: 0,
		Exp:      time.Now().UTC().Add(time.Minute),
		Accesses: parcel.AccessSet{{Source: source, Table: "contacts"}},
	}
}

func linkFloorCatalog(t *testing.T, leftName, rightName *core.Annotation, links ...catalog.EntityLink) *catalog.UnifiedCatalog {
	t.Helper()
	store := catalog.NewInMemoryEntityLinks()
	for _, l := range links {
		if err := store.Put("acme", l); err != nil {
			t.Fatal(err)
		}
	}
	reg := registry.NewInMemoryConnectorCatalog()
	for _, s := range []string{"crm", "hr"} {
		if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: s, AuthState: registry.AuthStateOK}); err != nil {
			t.Fatal(err)
		}
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{
				{Name: "id"}, {Name: "name", Annotation: leftName},
			}},
		}},
		"hr": {SourceID: "hr", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{
				{Name: "id"}, {Name: "name", Annotation: rightName},
			}},
		}},
	}}
	return catalog.NewUnifiedCatalog(reg, src, store)
}

func linkFloorFixture(t *testing.T, b Bounds, leftName, rightName *core.Annotation, links ...catalog.EntityLink) parcelFixture {
	t.Helper()
	fx := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	cat := linkFloorCatalog(t, leftName, rightName, links...)
	fx.f.cat = cat
	fx.f.planner = NewPlanner(cat, b)
	return fx
}

func joinedFloorParcel() parcel.Parcel {
	return parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1", Hop: 0,
		Exp: time.Now().UTC().Add(time.Minute),
		Accesses: parcel.AccessSet{
			{Source: "crm", Table: "contacts", Columns: []string{"id"}},
			{Source: "hr", Table: "contacts", Columns: []string{"id"}},
		},
		Links: []parcel.Link{{
			Name: "crm-hr", LeftSource: "crm", LeftField: "name",
			RightSource: "hr", RightField: "name",
		}},
	}
}

func TestOpenFloor_JoinKeyAboveFloorRefusesAProjectionOfBelowFloorColumns(t *testing.T) {
	restricted := &core.Annotation{Sensitivity: core.SensitivityRestricted}
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	caller := agentPrincipal("agent-1", "crm", "hr")

	for _, tc := range []struct {
		name              string
		leftAnn, rightAnn *core.Annotation
	}{
		{"left side labelled", restricted, nil},
		{"right side labelled", nil, restricted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := linkFloorFixture(t, b, tc.leftAnn, tc.rightAnn)
			pc := joinedFloorParcel()

			unjoined := pc
			unjoined.Links = nil
			if err := fx.f.checkOpenFloor(context.Background(), caller, unjoined); err != nil {
				t.Fatalf("fixture assumption broken: the projection alone must be below the floor, got %v", err)
			}

			if err := fx.f.checkOpenFloor(context.Background(), caller, pc); err == nil {
				t.Fatal("a join on an above-floor field must refuse even when every projected column is below it")
			}
		})
	}
}

func TestAboveFloor_UnknownSourceIsAboveFloor(t *testing.T) {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := floorFixture(t, core.SensitivityRestricted, b)
	above, err := fx.f.aboveFloor(context.Background(), "acme",
		parcel.AccessSet{{Source: "nosuchsource", Table: "contacts"}}, nil)
	if err != nil {
		t.Fatalf("an unknown source is an answer, not a classification failure: %v", err)
	}
	if !above {
		t.Fatal("an access naming a source outside the tenant catalog must classify above the floor")
	}
}

func TestAboveFloor_UnloadableCatalogErrors(t *testing.T) {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := floorFixture(t, core.SensitivityRestricted, b)
	fx.f.cat = catalog.NewUnifiedCatalog(nil, nil, nil)

	above, err := fx.f.aboveFloor(context.Background(), "acme",
		parcel.AccessSet{{Source: "crm", Table: "contacts"}}, nil)
	if !errors.Is(err, errFloorUnclassifiable) {
		t.Fatalf("want errFloorUnclassifiable, got %v", err)
	}
	if above {
		t.Fatal("the error is the signal; the bool must not also claim a classification")
	}
	cerr := fx.f.checkOpenFloor(context.Background(), agentPrincipal("agent-1", "crm"), floorParcel("crm"))
	var ce *core.Error
	if !errors.As(cerr, &ce) || ce.Code != core.PERMISSION_DENIED || ce.Message != parcelFloorMessage {
		t.Fatalf("checkOpenFloor must collapse the failure to PERMISSION_DENIED %q, got %v", parcelFloorMessage, cerr)
	}
}

func TestOpenFloor_LinkSideWithNoAccessRefuses(t *testing.T) {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := linkFloorFixture(t, b, nil, nil)
	pc := joinedFloorParcel()
	pc.Accesses = parcel.AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id"}}}

	if err := fx.f.checkOpenFloor(context.Background(), agentPrincipal("agent-1", "crm"), pc); err == nil {
		t.Fatal("a link side with no matching access must refuse: it cannot be classified at all")
	}
}

func TestAboveFloor_JoinKeyIsClassifiedAgainstTheAccessesOwnTable(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	for _, s := range []string{"crm", "hr"} {
		if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: s, AuthState: registry.AuthStateOK}); err != nil {
			t.Fatal(err)
		}
	}
	restricted := &core.Annotation{Sensitivity: core.SensitivityRestricted}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}}},
			{Name: "secrets", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name", Annotation: restricted}}},
		}},
		"hr": {SourceID: "hr", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}}},
		}},
	}}
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	fx.f.cat = catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())

	above, err := fx.f.aboveFloor(context.Background(), "acme",
		joinedFloorParcel().Accesses, joinedFloorParcel().Links)
	if err != nil {
		t.Fatalf("aboveFloor: %v", err)
	}
	if above {
		t.Fatal("the join key must be classified against contacts, the table the read lands on — not against crm.secrets, which this read never touches")
	}
}

func multiTableFloorFixture(t *testing.T, b Bounds, emailAnn *core.Annotation) parcelFixture {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	for _, s := range []string{"crm", "hr"} {
		if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: s, AuthState: registry.AuthStateOK}); err != nil {
			t.Fatal(err)
		}
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{
				{Name: "id"}, {Name: "email", Annotation: emailAnn},
			}},
			{Name: "orders", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "total"}}},
		}},
		"hr": {SourceID: "hr", Objects: []core.SchemaObject{
			{Name: "employees", Kind: "table", Columns: []core.SchemaColumn{
				{Name: "id"}, {Name: "email", Annotation: emailAnn},
			}},
		}},
	}}
	fx := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	fx.f.cat = catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
	return fx
}

func emailLink() parcel.Link {
	return parcel.Link{Name: "crm-hr", LeftSource: "crm", LeftField: "email",
		RightSource: "hr", RightField: "email"}
}

func TestAboveFloor_MultiTableJoinProbesOnlyTheTableCarryingTheField(t *testing.T) {
	accesses := parcel.AccessSet{
		{Source: "crm", Table: "contacts", Columns: []string{"id"}},
		{Source: "crm", Table: "orders", Columns: []string{"id"}},
		{Source: "hr", Table: "employees", Columns: []string{"id"}},
	}
	for _, tt := range []struct {
		name string
		ann  *core.Annotation
		want bool
	}{
		{"the join field is below the floor", nil, false},
		{"the join field is above it", &core.Annotation{Sensitivity: core.SensitivityRestricted}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
			fx := multiTableFloorFixture(t, b, tt.ann)
			above, err := fx.f.aboveFloor(context.Background(), "acme", accesses, []parcel.Link{emailLink()})
			if err != nil {
				t.Fatalf("aboveFloor: %v", err)
			}
			if above != tt.want {
				t.Fatalf("aboveFloor = %v, want %v — crm.orders carries no email column and this read never joins on it", above, tt.want)
			}
		})
	}
}

func TestAboveFloor_AJoinFieldNoTableCarriesStillRefuses(t *testing.T) {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
	fx := multiTableFloorFixture(t, b, nil)
	unknown := emailLink()
	unknown.LeftField, unknown.RightField = "ssn", "ssn"

	above, err := fx.f.aboveFloor(context.Background(), "acme", parcel.AccessSet{
		{Source: "crm", Table: "contacts", Columns: []string{"id"}},
		{Source: "hr", Table: "employees", Columns: []string{"id"}},
	}, []parcel.Link{unknown})
	if err != nil {
		t.Fatalf("aboveFloor: %v", err)
	}
	if !above {
		t.Fatal("a join key no table carries cannot be classified, and must refuse rather than pass as PUBLIC")
	}
}

func TestAboveFloor_SelfJoinClassifiesBothSides(t *testing.T) {
	selfJoin := []parcel.Link{{Name: "crm-self", LeftSource: "crm", LeftField: "id",
		RightSource: "crm", RightField: "name"}}
	accesses := parcel.AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id"}}}
	for _, tt := range []struct {
		name string
		ann  *core.Annotation
		want bool
	}{
		{"both sides below the floor", nil, false},
		{"the right side is above it", &core.Annotation{Sensitivity: core.SensitivityRestricted}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, "effects-svc")
			fx := linkFloorFixture(t, b, tt.ann, nil)
			above, err := fx.f.aboveFloor(context.Background(), "acme", accesses, selfJoin)
			if err != nil {
				t.Fatalf("aboveFloor: %v", err)
			}
			if above != tt.want {
				t.Fatalf("aboveFloor = %v, want %v on a self-join", above, tt.want)
			}
		})
	}
}
