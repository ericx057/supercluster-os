package federation

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func TestIssue_ReturnsWireNoRows_ThenOpenReturnsRows(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if wire == "" {
		t.Fatal("Issue must return a non-empty wire")
	}
	res, err := pf.f.Open(context.Background(), caller, wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if res.RowCount == 0 {
		t.Fatal("bearer scoped for every access must get rows back")
	}
}

func TestIssue_ScopedForOneOfTwoAccesses_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmHrQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	if wire != "" {
		t.Fatalf("denied Issue must return no wire, got %q", wire)
	}
}

func TestIssue_ApprovalRequiredAccess_DeniesWithApprovalRequired(t *testing.T) {
	pf := newParcelFixture(t, parcelApprovalYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	wantCode(t, err, core.APPROVAL_REQUIRED)
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestIssue_OperatorPrincipal_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	op := operatorPrincipal("acme")
	wire, err := pf.f.Issue(context.Background(), op, crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestIssue_InvalidPrincipal_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	_, err := pf.f.Issue(context.Background(), ambiguousPrincipal(), crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestIssue_JoinedQueryMintsAParcelCarryingTheResolvedLink(t *testing.T) {
	link := catalog.EntityLink{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, link)
	caller := agentPrincipal("agent-1", "crm", "hr")
	q := crmHrQuery()
	q.Links = []LinkRef{{Name: "crm-hr"}}

	wire, err := pf.f.Issue(context.Background(), caller, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if wire == "" {
		t.Fatal("Issue must return a non-empty wire")
	}

	pc, err := pf.sealer.Open(wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(pc.Links) != 1 {
		t.Fatalf("want 1 link, got %d: %+v", len(pc.Links), pc.Links)
	}
	got := pc.Links[0]
	if got.Name != "crm-hr" {
		t.Errorf("Links[0].Name = %q, want %q", got.Name, "crm-hr")
	}
	if got.LeftSource != "crm" || got.LeftField != "id" {
		t.Errorf("Links[0] left side = %s.%s, want crm.id", got.LeftSource, got.LeftField)
	}
	if got.RightSource != "hr" || got.RightField != "id" {
		t.Errorf("Links[0] right side = %s.%s, want hr.id", got.RightSource, got.RightField)
	}
}

func TestOpen_JoinedParcelReplaysTheJoinNotTheUnion(t *testing.T) {
	link := catalog.EntityLink{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, link)
	pf.f.deps = mapDeps{
		"crm": parcelDeps("crm", [][]any{
			{"1", "alice"}, {"2", "bob"},
			{"c3", "c-three"}, {"c4", "c-four"}, {"c5", "c-five"},
			{"c6", "c-six"}, {"c7", "c-seven"}, {"c8", "c-eight"},
		}),
		"hr": parcelDeps("hr", [][]any{
			{"1", "alice-hr"}, {"2", "bob-hr"},
			{"h3", "h-three"}, {"h4", "h-four"}, {"h5", "h-five"},
			{"h6", "h-six"}, {"h7", "h-seven"}, {"h8", "h-eight"},
		}),
	}
	c, err := cache.New(64, time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	WithCache(c)(pf.f)

	caller := agentPrincipal("agent-1", "crm", "hr")
	unjoined := crmHrQuery()
	unjoined.Limit = 100
	joined := unjoined
	joined.Links = []LinkRef{{Name: "crm-hr"}}
	ctx := context.Background()

	union, err := pf.f.Query(ctx, caller, unjoined)
	if err != nil {
		t.Fatalf("the union control read: %v", err)
	}
	if union.RowCount != 16 {
		t.Fatalf("fixture assumption broken: the union is %d rows, want 16", union.RowCount)
	}

	if _, err := pf.f.Issue(ctx, caller, unjoined); err != nil {
		t.Fatalf("priming Issue: %v", err)
	}

	wire, err := pf.f.Issue(ctx, caller, joined)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	res, err := pf.f.Open(ctx, caller, wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("the replay returned %d rows, want the join's 2 (16 means the unjoined entry was served for the joined parcel)", res.RowCount)
	}
}

func TestIssue_LinkSideTargetedTwiceRefusesTheMint(t *testing.T) {
	link := catalog.EntityLink{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, link)
	caller := agentPrincipal("agent-1", "crm", "hr")
	q := FederatedQuery{
		Targets: []Target{
			{Source: "crm", Object: "contacts", Fields: []string{"id"}},
			{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}},
			{Source: "hr", Object: "contacts", Fields: []string{"id", "name"}},
		},
		Links: []LinkRef{{Name: "crm-hr"}},
		Limit: 10,
	}

	wire, err := pf.f.Issue(context.Background(), caller, q)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED || ce.Message != parcelFloorMessage {
		t.Fatalf("Issue error = %v, want PERMISSION_DENIED %q", err, parcelFloorMessage)
	}
	if wire != "" {
		t.Fatal("a refused Issue must mint no wire")
	}

	ok := q
	ok.Targets = q.Targets[1:]
	if _, err := pf.f.Issue(context.Background(), caller, ok); err != nil {
		t.Fatalf("one target per link side must still mint: %v", err)
	}
}

func TestIssue_UnjoinedQuery_MintsNilLinks(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	pc, err := pf.sealer.Open(wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if pc.Links != nil {
		t.Fatalf("want nil Links, got %#v", pc.Links)
	}
}

func TestIssue_UnresolvableLinkName_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm", "hr")
	q := crmHrQuery()
	q.Links = []LinkRef{{Name: "no-such-link"}}

	wire, err := pf.f.Issue(context.Background(), caller, q)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND || ce.Message != replayFailedMessage {
		t.Fatalf("Issue error = %v, want SCHEMA_NOT_FOUND %q", err, replayFailedMessage)
	}
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestIssue_SelfJoinCatalogLink_DeniedAtMerge(t *testing.T) {
	link := catalog.EntityLink{Name: "self", LeftSource: "crm", LeftField: "id", RightSource: "crm", RightField: "id"}
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, link)
	caller := agentPrincipal("agent-1", "crm")
	q := crmQuery()
	q.Links = []LinkRef{{Name: "self"}}

	wire, err := pf.f.Issue(context.Background(), caller, q)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY || ce.Message != replayFailedMessage {
		t.Fatalf("Issue error = %v, want INVALID_QUERY %q", err, replayFailedMessage)
	}
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestIssue_CatalogAnswersDifferentlyOnSecondAsk_DeniedAtFloor(t *testing.T) {
	link := catalog.EntityLink{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
	pf := newParcelFixtureWithFlakyLink(t, parcelTwoSourceYAML, link)
	caller := agentPrincipal("agent-1", "crm", "hr")
	q := crmHrQuery()
	q.Links = []LinkRef{{Name: "crm-hr"}}

	wire, err := pf.f.Issue(context.Background(), caller, q)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED || ce.Message != parcelFloorMessage {
		t.Fatalf("Issue error = %v, want PERMISSION_DENIED %q", err, parcelFloorMessage)
	}
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestIssue_LinkRedefinedBetweenPlanAndMint_DeniedAtFloor(t *testing.T) {
	valid := catalog.EntityLink{Name: "customer", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
	selfJoin := catalog.EntityLink{Name: "customer", LeftSource: "crm", LeftField: "id", RightSource: "crm", RightField: "id"}
	pf := newParcelFixtureWithRedefinedLink(t, parcelTwoSourceYAML, valid, selfJoin)
	caller := agentPrincipal("agent-1", "crm", "hr")
	q := crmHrQuery()
	q.Links = []LinkRef{{Name: "customer"}}

	wire, err := pf.f.Issue(context.Background(), caller, q)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED || ce.Message != parcelFloorMessage {
		t.Fatalf("Issue error = %v, want PERMISSION_DENIED %q", err, parcelFloorMessage)
	}
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestIssue_GateDenyAfterPlanSucceeds_DeniedAtQuery(t *testing.T) {
	pf := newParcelFixture(t, parcelDenyCRMYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	if wire != "" {
		t.Fatal("denied Issue must return no wire")
	}
}

func TestOpen_ThirdAgentCopiedWire_DeniedOnBearer(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	thief := agentPrincipal("agent-3", "crm")
	_, err = pf.f.Open(context.Background(), thief, wire)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestOpen_OperatorPrincipal_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	op := operatorPrincipal("acme")
	_, err = pf.f.Open(context.Background(), op, wire)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestOpen_InvalidPrincipal_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	_, err := pf.f.Open(context.Background(), ambiguousPrincipal(), "whatever")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestOpen_CrossTenantWire_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	foreign := parcel.Parcel{
		V: parcel.Version, Tenant: "other-tenant", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(1 * time.Hour),
	}
	wire, err := pf.sealer.Seal(foreign)
	if err != nil {
		t.Fatalf("Seal foreign-tenant parcel: %v", err)
	}
	caller := agentPrincipal("agent-1", "crm")
	_, err = pf.f.Open(context.Background(), caller, wire)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestOpen_TransitiveClaimDeniedByBearersOwnScope(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm", "hr")
	wire, err := pf.f.Issue(context.Background(), issuer, crmHrQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	recipient := agentPrincipal("agent-2", "crm")
	_, err = pf.f.Open(context.Background(), recipient, childWire)
	wantCode(t, err, core.PERMISSION_DENIED)
	msg := err.Error()
	if strings.Contains(msg, "hr") || strings.Contains(msg, "crm") {
		t.Fatalf("deny message must name no access, got %q", msg)
	}
}

func TestOpen_PolicyTightenedBetweenHandoffAndOpen_Denies(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	republish(t, pf.svc, pf.priv, parcelDenyCRMYAML, "v2")

	recipient := agentPrincipal("agent-2", "crm")
	_, err = pf.f.Open(context.Background(), recipient, childWire)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestOpen_RateLimitedReplaySurfacesRateLimited(t *testing.T) {
	pf := newParcelFixture(t, parcelRateLimitYAML, policy.WithRateLimiter(policy.NewRateLimiter()))
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue (burns the 1/min budget): %v", err)
	}
	_, err = pf.f.Open(context.Background(), caller, wire)
	wantCode(t, err, core.RATE_LIMITED)
}

func TestOpen_HandoffUnionDuplicateLimitsNoDoubleRows(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wireA, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	manual := parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 99}},
		Hop:      0, Exp: time.Now().UTC().Add(1 * time.Hour),
	}
	wireB, err := pf.sealer.Seal(manual)
	if err != nil {
		t.Fatalf("Seal manual parent: %v", err)
	}

	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wireA, wireB}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	recipient := agentPrincipal("agent-2", "crm")
	res, err := pf.f.Open(context.Background(), recipient, childWire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("want 2 distinct rows (crm's fixture has 2), got %d — duplicate legs from an undeduped Union?", res.RowCount)
	}
}

func TestOpen_HandoffUnionColumnOrderNoDoubleRows(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	order := func(fields ...string) FederatedQuery {
		return FederatedQuery{Targets: []Target{
			{Source: "crm", Object: "contacts", Fields: fields},
		}, Limit: 10}
	}
	wireA, err := pf.f.Issue(context.Background(), issuer, order("id", "name"))
	if err != nil {
		t.Fatalf("Issue A: %v", err)
	}
	wireB, err := pf.f.Issue(context.Background(), issuer, order("name", "id"))
	if err != nil {
		t.Fatalf("Issue B: %v", err)
	}

	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wireA, wireB}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	res, err := pf.f.Open(context.Background(), agentPrincipal("agent-2", "crm"), childWire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("want 2 distinct rows (crm's fixture has 2), got %d — column-order variants surviving Union?", res.RowCount)
	}
}

func TestOpen_HandoffUnionReplaysAtTheNarrowestLimit(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	backend := &stubAdapter{cols: []string{"id", "name"}, rows: [][]any{{"1", "alice"}, {"2", "bob"}}}
	d := parcelDeps("crm", nil)
	d.Adapter = backend
	pf.f.deps = mapDeps{"crm": d}

	issuer := agentPrincipal("agent-1", "crm")
	narrow, err := pf.f.Issue(context.Background(), issuer, FederatedQuery{
		Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}}},
		Limit:   2,
	})
	if err != nil {
		t.Fatalf("Issue (narrow): %v", err)
	}
	wide, err := pf.sealer.Seal(parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{
			Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 50000,
		}},
		Hop: 0, Exp: time.Now().UTC().Add(1 * time.Hour),
	})
	if err != nil {
		t.Fatalf("Seal (wide): %v", err)
	}

	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{narrow, wide}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	backend.rows = [][]any{{"1", "alice"}, {"2", "bob"}, {"3", "carol"}, {"4", "dan"}, {"5", "eve"}}
	res, err := pf.f.Open(context.Background(), agentPrincipal("agent-2", "crm"), childWire)
	if err == nil {
		t.Fatalf("replay ran at the WIDER parent's limit and returned %d rows", res.RowCount)
	}
	wantCode(t, err, core.RESULT_TOO_LARGE)
}

func cachedParcelFixture(t *testing.T) (parcelFixture, *countingBackend) {
	t.Helper()
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	backend := &countingBackend{stubAdapter: stubAdapter{
		cols: []string{"id", "name"},
		rows: [][]any{{"1", "alice"}, {"2", "bob"}},
	}}
	d := parcelDeps("crm", nil)
	d.Adapter = backend
	pf.f.deps = mapDeps{"crm": d}
	enableTestCache(t, pf.f)
	return pf, backend
}

func TestOpen_DoesNotServeTheIssuersCachedRows(t *testing.T) {
	pf, backend := cachedParcelFixture(t)
	issuer := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if backend.Calls() != 1 {
		t.Fatalf("Issue must execute the read once, got %d backend calls", backend.Calls())
	}
	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	agent2 := agentPrincipal("agent-2", "crm")
	res, err := pf.f.Open(context.Background(), agent2, childWire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if backend.Calls() != 2 {
		t.Fatalf("Open served the issuer's cached rows: the leg gate never ran for agent-2 (backend calls %d)", backend.Calls())
	}
	if res.RowCount != 2 {
		t.Fatalf("want 2 rows, got %d", res.RowCount)
	}

	grandchild, err := pf.f.Handoff(context.Background(), agent2, []string{childWire}, "agent-3")
	if err != nil {
		t.Fatalf("Handoff (2nd hop): %v", err)
	}
	if _, err := pf.f.Open(context.Background(), agentPrincipal("agent-3", "crm"), grandchild); err != nil {
		t.Fatalf("Open (agent-3): %v", err)
	}
	if backend.Calls() != 3 {
		t.Fatalf("Open served a peer's cached rows: the leg gate never ran for agent-3 (backend calls %d)", backend.Calls())
	}
}

func TestOpen_ByTheIssuerItselfStillHitsTheCache(t *testing.T) {
	pf, backend := cachedParcelFixture(t)
	issuer := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := pf.f.Open(context.Background(), issuer, wire); err != nil {
		t.Fatalf("Open: %v", err)
	}
	if backend.Calls() != 1 {
		t.Fatalf("the issuer's own redemption must reuse its own entry, got %d backend calls", backend.Calls())
	}
}

func TestOpen_MalformedWire_SignatureRejected(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	_, err := pf.f.Open(context.Background(), caller, "not-a-valid-wire")
	wantCode(t, err, core.SIGNATURE_REJECTED)
}

func TestOpen_ExpiredParcel_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	expired := parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(-1 * time.Minute),
	}
	wire, err := pf.sealer.Seal(expired)
	if err != nil {
		t.Fatalf("Seal expired parcel: %v", err)
	}
	caller := agentPrincipal("agent-1", "crm")
	_, err = pf.f.Open(context.Background(), caller, wire)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_OperatorPrincipal_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	op := operatorPrincipal("acme")
	_, err = pf.f.Handoff(context.Background(), op, []string{wire}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_InvalidPrincipal_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	_, err := pf.f.Handoff(context.Background(), ambiguousPrincipal(), []string{"whatever"}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_ThirdAgentCopiedWire_DeniedOnBearer(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	thief := agentPrincipal("agent-3", "crm")
	_, err = pf.f.Handoff(context.Background(), thief, []string{wire}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_HopCapDenies(t *testing.T) {
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, Bounds{
		MaxSources: 8, MaxRowsPerLeg: 50000, MaxJoinedRows: 100000,
		ParcelMaxHop: 1, ParcelTTL: 15 * time.Minute,
	})
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	agent2 := agentPrincipal("agent-2", "crm")
	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff hop 0->1 (within cap): %v", err)
	}
	_, err = pf.f.Handoff(context.Background(), agent2, []string{childWire}, "agent-3")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_ChildExpNeverExceedsMinParents_AndIsNotRefreshed(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wireA, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	issued, err := pf.sealer.Open(wireA)
	if err != nil {
		t.Fatalf("Open (direct): %v", err)
	}

	earlier := time.Now().UTC().Add(1 * time.Minute)
	if !earlier.Before(issued.Exp) {
		t.Fatal("test fixture bug: earlier must be earlier than the issued parcel's Exp")
	}
	manual := parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: earlier,
	}
	wireB, err := pf.sealer.Seal(manual)
	if err != nil {
		t.Fatalf("Seal manual parent: %v", err)
	}

	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wireA, wireB}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	child, err := pf.sealer.Open(childWire)
	if err != nil {
		t.Fatalf("Open child: %v", err)
	}
	if !child.Exp.Equal(earlier) {
		t.Fatalf("child.Exp = %v, want min(parents.Exp) = %v", child.Exp, earlier)
	}

	agent2 := agentPrincipal("agent-2", "crm")
	grandchildWire, err := pf.f.Handoff(context.Background(), agent2, []string{childWire}, "agent-3")
	if err != nil {
		t.Fatalf("Handoff hop 2: %v", err)
	}
	grandchild, err := pf.sealer.Open(grandchildWire)
	if err != nil {
		t.Fatalf("Open grandchild: %v", err)
	}
	if !grandchild.Exp.Equal(earlier) {
		t.Fatalf("grandchild.Exp = %v, want unchanged min %v (Exp must never be refreshed)", grandchild.Exp, earlier)
	}
}

func crmHrLink() catalog.EntityLink {
	return catalog.EntityLink{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
}

func TestHandoff_MultiParentWithAJoinedParentRefuses(t *testing.T) {
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, crmHrLink())
	caller := agentPrincipal("agent-1", "crm", "hr")
	ctx := context.Background()

	joinedQ := crmHrQuery()
	joinedQ.Links = []LinkRef{{Name: "crm-hr"}}
	joined, err := pf.f.Issue(ctx, caller, joinedQ)
	if err != nil {
		t.Fatalf("Issue joined: %v", err)
	}
	plain, err := pf.f.Issue(ctx, caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue unjoined: %v", err)
	}

	for _, tc := range []struct {
		name    string
		parents []string
	}{
		{"joined first", []string{joined, plain}},
		{"joined second", []string{plain, joined}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := pf.f.Handoff(ctx, caller, tc.parents, "agent-2")
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
				t.Fatalf("Handoff error = %v, want PERMISSION_DENIED", err)
			}
			if !strings.Contains(ce.Message, "cannot be combined") {
				t.Fatalf("message must name this refusal, got %q", ce.Message)
			}
			if wire != "" {
				t.Fatal("a refused handoff must mint no wire")
			}
		})
	}
}

func TestHandoff_SingleParentCarriesTheLinkThrough(t *testing.T) {
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, crmHrLink())
	caller := agentPrincipal("agent-1", "crm", "hr")
	ctx := context.Background()

	q := crmHrQuery()
	q.Links = []LinkRef{{Name: "crm-hr"}}
	wire, err := pf.f.Issue(ctx, caller, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	parent, err := pf.sealer.Open(wire)
	if err != nil {
		t.Fatalf("Open parent: %v", err)
	}
	if len(parent.Links) != 1 {
		t.Fatalf("fixture assumption broken: the parent must carry exactly one link, got %#v", parent.Links)
	}

	childWire, err := pf.f.Handoff(ctx, caller, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	child, err := pf.sealer.Open(childWire)
	if err != nil {
		t.Fatalf("Open child: %v", err)
	}
	if len(child.Links) != 1 {
		t.Fatalf("the hop dropped the join: child.Links = %#v, want the parent's one link", child.Links)
	}
	got, want := child.Links[0], parent.Links[0]
	if got.Name != want.Name || got.LeftSource != want.LeftSource || got.LeftField != want.LeftField ||
		got.RightSource != want.RightSource || got.RightField != want.RightField {
		t.Fatalf("child link = %+v, want the parent's %+v", got, want)
	}
	if child.Hop != parent.Hop+1 {
		t.Fatalf("child.Hop = %d, want parent's %d + 1", child.Hop, parent.Hop)
	}
}

func TestHandoff_TwoUnjoinedParentsStillUnion(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm", "hr")
	ctx := context.Background()

	crmWire, err := pf.f.Issue(ctx, caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue crm: %v", err)
	}
	hrQ := FederatedQuery{Targets: []Target{{Source: "hr", Object: "contacts", Fields: []string{"id", "name"}}}, Limit: 10}
	hrWire, err := pf.f.Issue(ctx, caller, hrQ)
	if err != nil {
		t.Fatalf("Issue hr: %v", err)
	}

	childWire, err := pf.f.Handoff(ctx, caller, []string{crmWire, hrWire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	child, err := pf.sealer.Open(childWire)
	if err != nil {
		t.Fatalf("Open child: %v", err)
	}
	if child.Links != nil {
		t.Fatalf("an unjoined union must carry no links, got %#v", child.Links)
	}
	sources := map[string]bool{}
	for _, a := range child.Accesses {
		sources[a.Source] = true
	}
	if !sources["crm"] || !sources["hr"] {
		t.Fatalf("the union lost a parent's accesses: %+v", child.Accesses)
	}
}

func TestOpen_HandedOffJoinedParcelStillReplaysTheJoin(t *testing.T) {
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, crmHrLink())
	pf.f.deps = mapDeps{
		"crm": parcelDeps("crm", [][]any{
			{"1", "alice"}, {"2", "bob"},
			{"c3", "c-three"}, {"c4", "c-four"}, {"c5", "c-five"},
			{"c6", "c-six"}, {"c7", "c-seven"}, {"c8", "c-eight"},
		}),
		"hr": parcelDeps("hr", [][]any{
			{"1", "alice-hr"}, {"2", "bob-hr"},
			{"h3", "h-three"}, {"h4", "h-four"}, {"h5", "h-five"},
			{"h6", "h-six"}, {"h7", "h-seven"}, {"h8", "h-eight"},
		}),
	}
	issuer := agentPrincipal("agent-1", "crm", "hr")
	ctx := context.Background()

	q := crmHrQuery()
	q.Limit = 100
	q.Links = []LinkRef{{Name: "crm-hr"}}
	wire, err := pf.f.Issue(ctx, issuer, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	childWire, err := pf.f.Handoff(ctx, issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	recipient := agentPrincipal("agent-2", "crm", "hr")
	res, err := pf.f.Open(ctx, recipient, childWire)
	if err != nil {
		t.Fatalf("Open by the recipient: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("the handed-off replay returned %d rows, want the join's 2 (16 means the hop dropped the link)", res.RowCount)
	}
}

func TestHandoff_EmptyParents_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	_, err := pf.f.Handoff(context.Background(), caller, nil, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_MalformedParentWire_SignatureRejected(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	_, err := pf.f.Handoff(context.Background(), caller, []string{"not-a-valid-wire"}, "agent-2")
	wantCode(t, err, core.SIGNATURE_REJECTED)
}

func TestHandoff_ExpiredParent_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	expired := parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(-1 * time.Minute),
	}
	wire, err := pf.sealer.Seal(expired)
	if err != nil {
		t.Fatalf("Seal expired parent: %v", err)
	}
	_, err = pf.f.Handoff(context.Background(), caller, []string{wire}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_CrossTenantParent_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	foreign := parcel.Parcel{
		V: parcel.Version, Tenant: "other-tenant", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(1 * time.Hour),
	}
	wire, err := pf.sealer.Seal(foreign)
	if err != nil {
		t.Fatalf("Seal foreign-tenant parent: %v", err)
	}
	_, err = pf.f.Handoff(context.Background(), caller, []string{wire}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_ForeignTenantParentIsIndistinguishableFromNotYours(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")

	seal := func(tenant, bearer string, exp time.Time) string {
		t.Helper()
		w, err := pf.sealer.Seal(parcel.Parcel{
			V: parcel.Version, Tenant: tenant, Bearer: bearer,
			Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
			Hop:      0, Exp: exp,
		})
		if err != nil {
			t.Fatalf("Seal: %v", err)
		}
		return w
	}
	deny := func(wire string) string {
		t.Helper()
		_, err := pf.f.Handoff(context.Background(), caller, []string{wire}, "agent-2")
		wantCode(t, err, core.PERMISSION_DENIED)
		return err.Error()
	}
	live := time.Now().UTC().Add(1 * time.Hour)
	dead := time.Now().UTC().Add(-1 * time.Minute)

	notMine := deny(seal("acme", "agent-9", live))
	foreignLive := deny(seal("other-tenant", "agent-1", live))
	foreignDead := deny(seal("other-tenant", "agent-1", dead))

	if foreignLive != notMine {
		t.Fatalf("a foreign-tenant parent is distinguishable from one that is simply not the caller's:\n got  %q\n want %q", foreignLive, notMine)
	}
	if foreignDead != foreignLive {
		t.Fatalf("a cross-tenant holder learns whether the parent is still live:\n got  %q\n want %q", foreignDead, foreignLive)
	}
}

func TestHandoff_OwnTenantExpiredParentStillDeniesOnExpiry(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.sealer.Seal(parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(-1 * time.Minute),
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	_, err = pf.f.Handoff(context.Background(), caller, []string{wire}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
	if !strings.Contains(err.Error(), "expired") {
		t.Fatalf("an own-tenant expired parent must still deny on expiry, got %q", err.Error())
	}
}

func TestHandoff_InvalidRecipient_Denied(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	for _, to := range []string{"", "agent-1"} {
		_, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, to)
		wantCode(t, err, core.PERMISSION_DENIED)
	}
}

func TestConcurrentHandoffAndOpen_NoRace(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm", "hr")
	wire, err := pf.f.Issue(context.Background(), issuer, crmHrQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := pf.f.Open(context.Background(), issuer, wire); err != nil {
				t.Errorf("Open: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-child"); err != nil {
				t.Errorf("Handoff: %v", err)
			}
		}()
	}
	wg.Wait()
}
