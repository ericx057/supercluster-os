package federation

import (
	"context"
	"errors"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

const svcAgent = "effects-svc"

func svcPrincipal() agent.Principal { return agentPrincipal(svcAgent, "crm", "hr") }

func delegated(t *testing.T, pf parcelFixture, by string, q FederatedQuery) string {
	t.Helper()
	issuer := agentPrincipal(by, "crm", "hr")
	wire, err := pf.f.Issue(context.Background(), issuer, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	child, err := pf.f.Delegate(context.Background(), issuer, []string{wire}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	return child
}

func crmSpend(wire, redeemer string) SpendRequest {
	return SpendRequest{Wire: wire, Redeemer: redeemer, Scope: []string{"crm", "hr"}, Source: "crm", Table: "contacts"}
}

func TestSpend_OnlyTheDelegatorCanDriveTheWire(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err != nil {
		t.Fatalf("Spend by the delegator: %v", err)
	}
	if res.RowCount == 0 {
		t.Fatal("a spend by the delegator must replay the read")
	}

	_, err = pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-2"))
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestSpend_PeerRefusalIsByteIdenticalToTheBearerRefusal(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	_, peerErr := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-2"))
	issued, err := pf.f.Issue(context.Background(), agentPrincipal("agent-1", "crm"), crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	_, bearerErr := pf.f.Open(context.Background(), agentPrincipal("agent-9", "crm"), issued)

	if peerErr == nil || bearerErr == nil {
		t.Fatalf("both must refuse: peer=%v bearer=%v", peerErr, bearerErr)
	}
	if peerErr.Error() != bearerErr.Error() {
		t.Fatalf("redeemer refusal %q must be byte-identical to the bearer refusal %q",
			peerErr.Error(), bearerErr.Error())
	}
}

func TestOpen_RefusesARedeemerBoundWire(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	_, err := pf.f.Open(context.Background(), svcPrincipal(), wire)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestSpend_RefusesAWireWithNoRedeemer(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	handed, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, svcAgent)
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	_, err = pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(handed, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestSpend_EmptyRedeemerAssertionRefused(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, ""))
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestSpend_RedeemerNeverReachesTheCaller(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	const delegator = "agent-secret-name"
	wire := delegated(t, pf, delegator, crmQuery())

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, delegator))
	if err != nil {
		t.Fatalf("Spend: %v", err)
	}
	for _, rec := range res.Records {
		for k, v := range rec.Fields {
			if strings.Contains(k, delegator) || strings.Contains(v, delegator) {
				t.Fatalf("redeemer leaked into the result: %s=%s", k, v)
			}
		}
	}
	if strings.Contains(res.ParcelDigest, delegator) || strings.Contains(res.ContentSHA, delegator) {
		t.Fatal("redeemer leaked into a result identifier")
	}

	_, derr := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "someone-else"))
	if derr == nil {
		t.Fatal("expected a refusal")
	}
	if strings.Contains(derr.Error(), delegator) {
		t.Fatalf("redeemer leaked into the refusal message: %q", derr.Error())
	}
}

func TestHandoff_RefusesARedeemerBoundParent(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	_, err := pf.f.Handoff(context.Background(), svcPrincipal(), []string{wire}, "agent-3")
	wantCode(t, err, core.PERMISSION_DENIED)

	_, err = pf.f.Delegate(context.Background(), svcPrincipal(), []string{wire}, "agent-3")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestSpend_ReplaysOnlyTheNamedAccess(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmHrQuery())

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err != nil {
		t.Fatalf("Spend: %v", err)
	}
	if len(res.Sources) != 1 || res.Sources[0] != "crm" {
		t.Fatalf("spend must replay only the named access, got sources %v", res.Sources)
	}
}

func TestSpend_UnnamedAccessRefused(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmHrQuery())

	req := crmSpend(wire, "agent-1")
	req.Source = ""
	_, err := pf.f.Spend(context.Background(), svcPrincipal(), req)
	wantCode(t, err, core.INVALID_QUERY)
}

func TestSpend_UnmatchedAccessRefusalNamesNothing(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	req := crmSpend(wire, "agent-1")
	req.Source = "hr"
	_, err := pf.f.Spend(context.Background(), svcPrincipal(), req)
	wantCode(t, err, core.PERMISSION_DENIED)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Message != parcelFloorMessage {
		t.Fatalf("unmatched-access refusal %q must be the uniform refusal %q", err, parcelFloorMessage)
	}
	if strings.Contains(err.Error(), "hr") || strings.Contains(err.Error(), "crm") {
		t.Fatalf("refusal names a source: %q", err.Error())
	}
}

func TestSpend_RefusesAResultThatFillsTheRowCap(t *testing.T) {
	b := DefaultBounds()
	b.MaxRowsPerLeg = 2
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	wire := delegated(t, pf, "agent-1", crmQuery())

	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Message != parcelFloorMessage {
		t.Fatalf("the row-cap refusal must be the uniform spend denial, got %v", err)
	}
}

func joinedDelegated(t *testing.T, pf parcelFixture, by string) string {
	t.Helper()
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
	q := crmHrQuery()
	q.Links = []LinkRef{{Name: "crm-hr"}}
	return delegated(t, pf, by, q)
}

func TestSpend_JoinedParcelReplaysTheJoin(t *testing.T) {
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, crmHrLink())
	wire := joinedDelegated(t, pf, "agent-1")

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err != nil {
		t.Fatalf("Spend: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("the spend returned %d rows, want the join's 2 (8 is the crm leg alone; a planner refusal means the narrowing still runs)", res.RowCount)
	}
	rec := res.Records[0]
	if rec.Fields["name"] == "" {
		t.Fatalf("no crm field in the joined record: %+v", rec.Fields)
	}
	if rec.Fields["hr__name"] == "" {
		t.Fatalf("no hr field in the joined record — only the left leg ran: %+v", rec.Fields)
	}
}

func TestSpend_JoinedParcelStillRefusesAnAccessItDoesNotName(t *testing.T) {
	pf := newParcelFixtureWithLink(t, parcelTwoSourceYAML, crmHrLink())
	wire := joinedDelegated(t, pf, "agent-1")

	req := crmSpend(wire, "agent-1")
	req.Table = "orders"
	_, err := pf.f.Spend(context.Background(), svcPrincipal(), req)
	wantCode(t, err, core.PERMISSION_DENIED)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Message != parcelFloorMessage {
		t.Fatalf("unnamed-access refusal on a joined parcel %q must be the uniform refusal %q", err, parcelFloorMessage)
	}
	if strings.Contains(err.Error(), "orders") {
		t.Fatalf("refusal names the table it did not find: %q", err.Error())
	}
}

func TestSpendAccesses_KeepsTheLinkedComponentAndNothingElse(t *testing.T) {
	acc := func(source, table string) parcel.Access {
		return parcel.Access{Source: source, Table: table}
	}
	link := func(left, right string) parcel.Link {
		return parcel.Link{Name: left + "-" + right, LeftSource: left, LeftField: "id", RightSource: right, RightField: "id"}
	}
	three := parcel.AccessSet{acc("crm", "contacts"), acc("hr", "contacts"), acc("finance", "invoices")}

	for _, tt := range []struct {
		name     string
		accesses parcel.AccessSet
		links    []parcel.Link
		source   string
		table    string
		want     []string
	}{
		{
			name:     "no links narrows to the one named access",
			accesses: parcel.AccessSet{acc("crm", "contacts"), acc("hr", "contacts")},
			source:   "crm", table: "contacts",
			want: []string{"crm"},
		},
		{
			name:     "a joined pair replays both legs",
			accesses: parcel.AccessSet{acc("crm", "contacts"), acc("hr", "contacts")},
			links:    []parcel.Link{link("crm", "hr")},
			source:   "crm", table: "contacts",
			want: []string{"crm", "hr"},
		},
		{
			name:     "spending the UNLINKED access drops the joined pair",
			accesses: three,
			links:    []parcel.Link{link("crm", "hr")},
			source:   "finance", table: "invoices",
			want: []string{"finance"},
		},
		{
			name:     "spending a linked access drops the unlinked one",
			accesses: three,
			links:    []parcel.Link{link("crm", "hr")},
			source:   "crm", table: "contacts",
			want: []string{"crm", "hr"},
		},
		{
			name:     "the component is TRANSITIVE, not one hop",
			accesses: three,
			links:    []parcel.Link{link("crm", "hr"), link("hr", "finance")},
			source:   "crm", table: "contacts",
			want: []string{"crm", "hr", "finance"},
		},
		{
			name:     "the named source contributes the named access alone",
			accesses: parcel.AccessSet{acc("crm", "contacts"), acc("crm", "orders"), acc("hr", "contacts")},
			links:    []parcel.Link{link("crm", "hr")},
			source:   "crm", table: "contacts",
			want: []string{"crm", "hr"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := spendAccesses(tt.accesses, tt.links, tt.source, tt.table)
			if len(got) != len(tt.want) {
				t.Fatalf("kept %d accesses %+v, want %v", len(got), got, tt.want)
			}
			for i, src := range tt.want {
				if got[i].Source != src {
					t.Fatalf("kept[%d].Source = %q, want %q (full: %+v)", i, got[i].Source, src, got)
				}
			}
			named := false
			for _, a := range got {
				if a.Source == tt.source && a.Table == tt.table {
					named = true
				}
			}
			if !named {
				t.Fatalf("the named access %s.%s was dropped: %+v", tt.source, tt.table, got)
			}
		})
	}
}

func TestMerge_AThirdLegUnderOneLinkRefuses(t *testing.T) {
	legs := []legRows{{Source: "crm"}, {Source: "hr"}, {Source: "finance"}}
	_, _, err := merge(legs, []catalog.EntityLink{crmHrLink()}, 100)
	wantCode(t, err, core.INVALID_QUERY)
	if !strings.Contains(err.Error(), "finance") {
		t.Fatalf("the refusal must be equiJoin's own leg check, got %v", err)
	}
}

func TestSpend_JoinedSpendNeedsBothLinkSidesOnTheServiceList(t *testing.T) {
	for _, tt := range []struct {
		name   string
		listed []string
		refuse bool
	}{
		{"only the named leg listed", []string{"crm"}, true},
		{"both legs listed", []string{"crm", "hr"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent)
			b.A2AServiceSources = map[string][]string{"acme": tt.listed}
			pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
			cat := newParcelCatalog(t, crmHrLink())
			pf.f.cat = cat
			pf.f.planner = NewPlanner(cat, b)

			wire := joinedDelegated(t, pf, "agent-1")
			res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			if tt.refuse {
				wantCode(t, err, core.PERMISSION_DENIED)
				var ce *core.Error
				if !errors.As(err, &ce) || ce.Message != parcelFloorMessage {
					t.Fatalf("the refusal must be the uniform one, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("both sides listed must permit the spend: %v", err)
			}
			if res.RowCount != 2 {
				t.Fatalf("the permitted spend returned %d rows, want the join's 2", res.RowCount)
			}
		})
	}
}

func TestSpend_UnjoinedParcelStillNarrowsToOneAccess(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmHrQuery())

	res, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err != nil {
		t.Fatalf("Spend: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("the narrowed spend returned %d rows, want crm's 2 (4 is the unnarrowed union of both legs)", res.RowCount)
	}
	for _, rec := range res.Records {
		for name, v := range rec.Fields {
			if strings.HasSuffix(v, "-hr") || strings.HasPrefix(name, "hr__") {
				t.Fatalf("an hr field reached a spend narrowed to crm: %s=%s in %+v", name, v, rec.Fields)
			}
		}
	}
}
