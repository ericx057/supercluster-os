package federation

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func a2aServiceBounds(floor, unannotated core.Sensitivity, serviceID string, sources ...string) Bounds {
	b := a2aBounds(floor, unannotated, serviceID)
	b.A2AServiceSources = map[string][]string{"acme": sources}
	return b
}

func TestParcel_ServiceIdentityMayNotMint(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))

	holder := agentPrincipal("agent-1", "crm", "hr")
	parent, err := fx.f.Issue(context.Background(), holder, crmQuery())
	if err != nil {
		t.Fatalf("issue by the holder: %v", err)
	}
	borne, err := fx.f.Handoff(context.Background(), holder, []string{parent}, svcAgent)
	if err != nil {
		t.Fatalf("handoff to the service: %v", err)
	}

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"issue", func() error {
			_, err := fx.f.Issue(context.Background(), svcPrincipal(), crmQuery())
			return err
		}},
		{"handoff a wire it bears", func() error {
			_, err := fx.f.Handoff(context.Background(), svcPrincipal(), []string{borne}, "agent-2")
			return err
		}},
		{"delegate a wire it bears", func() error {
			_, err := fx.f.Delegate(context.Background(), svcPrincipal(), []string{borne}, "agent-2")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode(t, tc.call(), core.PERMISSION_DENIED)
		})
	}

	if _, err := fx.f.Issue(context.Background(), holder, crmQuery()); err != nil {
		t.Fatalf("an ordinary agent must still mint: %v", err)
	}
}

func TestParcel_SelfDelegateIsRefused(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	holder := agentPrincipal("agent-1", "crm", "hr")
	parent, err := pf.f.Issue(context.Background(), holder, crmQuery())
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"delegate to self", func() error {
			_, err := pf.f.Delegate(context.Background(), holder, []string{parent}, "agent-1")
			return err
		}},
		{"handoff to self", func() error {
			_, err := pf.f.Handoff(context.Background(), holder, []string{parent}, "agent-1")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode(t, tc.call(), core.PERMISSION_DENIED)
		})
	}
}

func TestSpend_ServiceIdentityBoundedToConfiguredSources(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sources []string
		wantErr bool
	}{
		{"listed", []string{"crm"}, false},
		{"unlisted", []string{"hr"}, true},
		{"tenant has no list at all", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, tc.sources...)
			pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
			wire := delegated(t, pf, "agent-1", crmQuery())

			_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			if tc.wantErr {
				wantCode(t, err, core.PERMISSION_DENIED)
				var ce *core.Error
				if !errors.As(err, &ce) || ce.Message != parcelFloorMessage {
					t.Fatalf("bound refusal %q must be the uniform refusal %q", err, parcelFloorMessage)
				}
				return
			}
			if err != nil {
				t.Fatalf("a listed source must redeem: %v", err)
			}
		})
	}
}

func TestSpend_SourceBoundDoesNotApplyToOrdinaryCallers(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent)
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)

	issuer := agentPrincipal("agent-1", "crm", "hr")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := pf.f.Open(context.Background(), issuer, wire); err != nil {
		t.Fatalf("the service source list must not bind an ordinary caller: %v", err)
	}
}

func TestQuery_ServiceIdentityMayNotReadDirectly(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr")
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)

	_, err := pf.f.Query(context.Background(), svcPrincipal(), crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)

	if _, err := pf.f.Query(context.Background(), agentPrincipal("agent-1", "crm"), crmQuery()); err != nil {
		t.Fatalf("an ordinary agent must still read: %v", err)
	}
}

func TestQuery_UnsetServiceIdentityMatchesNobody(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, "", "crm", "hr")
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)

	op := agent.Principal{Tenant: "acme", Scope: agent.Scope{All: true}}
	if _, err := pf.f.Query(context.Background(), op, crmQuery()); err != nil {
		t.Fatalf("an empty service identity must match no principal, got %v", err)
	}
}

func TestQuery_ServiceRefusalIsGatedOnA2AEnabled(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr")
	b.A2AEnabled = false
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)

	if _, err := pf.f.Query(context.Background(), svcPrincipal(), crmQuery()); err != nil {
		t.Fatalf("with A2A disabled the configured id is an ordinary agent: %v", err)
	}
}

func TestSpend_CannotExceedTheProposersOwnScope(t *testing.T) {
	fx := floorFixture(t, core.SensitivityInternal,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))

	issuer := agentPrincipal("agent-1", "crm", "hr")
	wire, err := fx.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	uncleared := agentPrincipal("agent-2", "hr")
	handed, err := fx.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}
	if _, err := fx.f.Open(context.Background(), uncleared, handed); err == nil {
		t.Fatal("an uncleared bearer must not Open a parcel over a source it has no grant on")
	}

	child, err := fx.f.Delegate(context.Background(), uncleared, []string{handed}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	req := SpendRequest{Wire: child, Redeemer: "agent-2", Scope: []string{"hr"}, Source: "crm", Table: "contacts"}
	res, err := fx.f.Spend(context.Background(), svcPrincipal(), req)
	if err == nil {
		t.Fatalf("ESCALATION: an uncleared proposer drove a spend of %d rows over crm", res.RowCount)
	}
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestSpend_UnassertedScopeRefusesRatherThanUsingTheServices(t *testing.T) {
	fx := floorFixture(t, core.SensitivityInternal,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))
	wire := delegated(t, parcelFixture{f: fx.f, sealer: fx.sealer}, "agent-1", crmQuery())

	req := SpendRequest{Wire: wire, Redeemer: "agent-1", Source: "crm", Table: "contacts"}
	if _, err := fx.f.Spend(context.Background(), svcPrincipal(), req); err == nil {
		t.Fatal("a spend asserting no proposer scope must refuse, not inherit the service's")
	}
}

func TestSpend_AssertedScopeCannotExceedTheServices(t *testing.T) {
	for _, tc := range []struct {
		name     string
		asserted []string
		wantErr  bool
	}{
		{"exactly the service's", []string{"crm"}, false},
		{"a subset", []string{"crm"}, false},
		{"names a source the service does not hold", []string{"crm", "payroll"}, false},
		{"only a source the service does not hold", []string{"payroll"}, true},
		{"disjoint from the service", []string{"hr"}, true},
		{"empty strings only", []string{"", " "}, true},
		{"unasserted", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm")
			pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
			wire := delegated(t, pf, "agent-1", crmQuery())

			req := SpendRequest{Wire: wire, Redeemer: "agent-1", Scope: tc.asserted, Source: "crm", Table: "contacts"}
			_, err := pf.f.Spend(context.Background(), svcPrincipal(), req)
			if tc.wantErr {
				wantCode(t, err, core.PERMISSION_DENIED)
				return
			}
			if err != nil {
				t.Fatalf("a scope inside both ceilings must redeem: %v", err)
			}
		})
	}
}

func TestSpend_UnclearedRefusalsAreIndistinguishable(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr")
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	wire := delegated(t, pf, "agent-1", crmQuery())

	spendWith := func(scope []string) string {
		_, err := pf.f.Spend(context.Background(), svcPrincipal(),
			SpendRequest{Wire: wire, Redeemer: "agent-1", Scope: scope, Source: "crm", Table: "contacts"})
		if err == nil {
			t.Fatalf("scope %v must refuse", scope)
		}
		return err.Error()
	}
	partial := spendWith([]string{"hr"})
	disjoint := spendWith([]string{"payroll"})
	if partial != disjoint {
		t.Fatalf("uncleared refusals must be indistinguishable: partial=%q disjoint=%q", partial, disjoint)
	}
}

func TestSpend_AssertedScopeCannotExceedTheServicesOwnToken(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr")
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)

	issuer := agentPrincipal("agent-1", "crm", "hr")
	hrQuery := FederatedQuery{Targets: []Target{{Source: "hr", Object: "contacts", Fields: []string{"name"}}}}
	parent, err := pf.f.Issue(context.Background(), issuer, hrQuery)
	if err != nil {
		t.Fatalf("Issue over hr: %v", err)
	}
	child, err := pf.f.Delegate(context.Background(), issuer, []string{parent}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}

	narrowService := agentPrincipal(svcAgent, "crm")
	req := SpendRequest{Wire: child, Redeemer: "agent-1", Scope: []string{"hr"}, Source: "hr", Table: "contacts"}
	res, err := pf.f.Spend(context.Background(), narrowService, req)
	if err == nil {
		t.Fatalf("ESCALATION: a spend replayed %d rows over hr, which the service holds no token for", res.RowCount)
	}
	wantCode(t, err, core.PERMISSION_DENIED)
}

func clientBody(t *testing.T, err error) string {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("a refusal that is not a *core.Error reaches the client as a generic INTERNAL_ERROR: %v", err)
	}
	b, merr := json.Marshal(struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}{Code: int(ce.Code), Message: ce.Message})
	if merr != nil {
		t.Fatal(merr)
	}
	return string(b)
}

func TestSpend_DenialCausesReachTheOperatorNotTheClient(t *testing.T) {
	type probe struct {
		name           string
		wantCause      string
		maxRedemptions int
		maxRowsPerLeg  int
		wantBody       string
		run            func(fx parcelFixture) error
	}
	const (
		bodyNotAuthorized          = `{"code":1,"message":"parcel: bearer not authorized for every access"}`
		bodyReplayFailed           = `{"code":4,"message":"parcel: access replay failed"}`
		bodyNotParentBearer        = `{"code":1,"message":"parcel: caller is not the bearer of every parent"}`
		bodySpendLimitBelowCeiling = `{"code":1,"message":"parcel: sealed limit is below the operator's per-leg ceiling"}`
	)
	probes := []probe{
		{"above the floor", "above_open_floor", 0, 0, "", func(fx parcelFixture) error {
			issuer := agentPrincipal("agent-1", "crm", "hr")
			wire, err := fx.f.Issue(context.Background(), issuer, crmQuery())
			if err != nil {
				return err
			}
			_, err = fx.f.Open(context.Background(), issuer, wire)
			return err
		}},
		{"not the redeemer", "redeemer_mismatch", 0, 0, "", func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-9"))
			return err
		}},
		{"not the bearer", "bearer_mismatch", 0, 0, "", func(fx parcelFixture) error {
			wire, err := fx.f.Issue(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmQuery())
			if err != nil {
				return err
			}
			_, err = fx.f.Open(context.Background(), agentPrincipal("agent-2", "crm", "hr"), wire)
			return err
		}},
		{"the bearer's id in another tenant", "bearer_tenant_mismatch", 0, 0, "", func(fx parcelFixture) error {
			wire, err := fx.f.Issue(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmQuery())
			if err != nil {
				return err
			}
			foreign := agentPrincipal("agent-1", "crm", "hr")
			foreign.Tenant = "other"
			_, err = fx.f.Open(context.Background(), foreign, wire)
			return err
		}},
		{"bearer not authorized for every access", "bearer_not_authorized", 0, 0, bodyNotAuthorized, func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			req := crmSpend(wire, "agent-1")
			req.Scope = []string{"hr"}
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), req)
			return err
		}},
		{"replay failed", causeReplayFailed, 0, 0, bodyReplayFailed, func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			delete(fx.f.deps.(mapDeps), "crm")
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			return err
		}},
		{"handoff of a redeemer-bound parent", "handoff_redeemer_bound", 0, 0, bodyNotParentBearer, func(fx parcelFixture) error {
			issuer := agentPrincipal("agent-1", "crm", "hr")
			parent, err := fx.f.Issue(context.Background(), issuer, crmQuery())
			if err != nil {
				return err
			}
			bound, err := fx.f.Delegate(context.Background(), issuer, []string{parent}, "agent-2")
			if err != nil {
				return err
			}
			_, err = fx.f.Handoff(context.Background(), agentPrincipal("agent-2", "crm", "hr"), []string{bound}, "agent-3")
			return err
		}},
		{"handoff of a parent it does not bear", "handoff_bearer_mismatch", 0, 0, bodyNotParentBearer, func(fx parcelFixture) error {
			parent, err := fx.f.Issue(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmQuery())
			if err != nil {
				return err
			}
			_, err = fx.f.Handoff(context.Background(), agentPrincipal("agent-2", "crm", "hr"), []string{parent}, "agent-3")
			return err
		}},
		{"handoff of a parent from another tenant", "handoff_tenant_mismatch", 0, 0, bodyNotParentBearer, func(fx parcelFixture) error {
			parent, err := fx.f.Issue(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmQuery())
			if err != nil {
				return err
			}
			foreign := agentPrincipal("agent-1", "crm", "hr")
			foreign.Tenant = "other"
			_, err = fx.f.Handoff(context.Background(), foreign, []string{parent}, "agent-3")
			return err
		}},
		{"spend fills the row cap", "spend_row_cap", 0, 2, "", func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			return err
		}},
		{"spend limit below the ceiling", "spend_limit_below_ceiling", 0, 0, bodySpendLimitBelowCeiling, func(fx parcelFixture) error {
			capped := crmQuery()
			capped.Limit = 2
			wire := delegated(t, fx, "agent-1", capped)
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			return err
		}},
		{"access not named", "access_not_named", 0, 0, "", func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			req := crmSpend(wire, "agent-1")
			req.Table = "orders"
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), req)
			return err
		}},
		{"redeemer unasserted", "redeemer_unasserted", 0, 0, "", func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			req := crmSpend(wire, "")
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), req)
			return err
		}},
		{"proposer scope unasserted", "proposer_scope_unasserted", 0, 0, "", func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			req := SpendRequest{Wire: wire, Redeemer: "agent-1", Source: "crm", Table: "contacts"}
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), req)
			return err
		}},
		{"redemption ceiling exhausted", causeRedemptionCeiling, 1, 0, "", func(fx parcelFixture) error {
			wire := delegated(t, fx, "agent-1", crmQuery())
			if _, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
				return err
			}
			_, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			return err
		}},
	}

	seenCauses := map[string]string{}
	var uniformBodies, uniformNames []string
	for _, pr := range probes {
		t.Run(pr.name, func(t *testing.T) {
			if prev, dup := seenCauses[pr.wantCause]; dup {
				t.Fatalf("cause %q is already driven by %q — a cause that is not distinct tells the operator nothing", pr.wantCause, prev)
			}
			seenCauses[pr.wantCause] = pr.name

			b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr")
			b.A2AMaxRedemptions = pr.maxRedemptions
			if pr.maxRowsPerLeg > 0 {
				b.MaxRowsPerLeg = pr.maxRowsPerLeg
			}
			fx := floorFixture(t, core.SensitivityRestricted, b)
			sink := fx.f.prov.Audit.(*audit.InMemSink)

			logged := captureLogs(t)
			err := pr.run(fx)
			if err == nil {
				t.Fatalf("%s must refuse", pr.name)
			}
			body := clientBody(t, err)
			if pr.wantBody == "" {
				uniformBodies = append(uniformBodies, body)
				uniformNames = append(uniformNames, pr.name)
			} else if body != pr.wantBody {
				t.Fatalf("client body = %s, want %s — this refusal is client-facing and pinned", body, pr.wantBody)
			}

			if strings.Contains(body, pr.wantCause) {
				t.Fatalf("the cause %q reached the client body %s — that is the classification oracle the collapse exists to close", pr.wantCause, body)
			}

			if !strings.Contains(logged.String(), "cause="+pr.wantCause) {
				t.Fatalf("the operator log must carry the server-side cause %q, got %q", pr.wantCause, logged.String())
			}

			var denials []string
			for _, e := range sink.All() {
				if strings.Contains(string(e.Payload), "_deny ") {
					denials = append(denials, string(e.Payload))
				}
			}
			if len(denials) == 0 {
				t.Fatalf("no denial envelope was audited for %s", pr.name)
			}
			last := denials[len(denials)-1]
			if !strings.Contains(last, "cause="+pr.wantCause) {
				t.Fatalf("the audit must record the server-side cause %q, got %q", pr.wantCause, last)
			}
		})
	}

	if len(uniformBodies) < 9 {
		t.Fatalf("only %d collapsed refusals (%v) — the byte-identity check below needs at least 9 to mean anything", len(uniformBodies), uniformNames)
	}
	for i := 1; i < len(uniformBodies); i++ {
		if uniformBodies[i] != uniformBodies[0] {
			t.Fatalf("collapsed refusal bodies must stay byte-identical: %s=%s vs %s=%s",
				uniformNames[0], uniformBodies[0], uniformNames[i], uniformBodies[i])
		}
	}
	if wantParcelFloorBody := `{"code":1,"message":"` + parcelFloorMessage + `"}`; len(uniformBodies) > 0 && uniformBodies[0] != wantParcelFloorBody {
		t.Fatalf("the collapsed refusals drifted off parcelFloorMessage: got %s, want %s", uniformBodies[0], wantParcelFloorBody)
	}
}

func TestSpendLimitBelowCeiling_DoesNotDiscloseTheCeiling(t *testing.T) {
	b := a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr")
	fx := floorFixture(t, core.SensitivityRestricted, b)

	capped := crmQuery()
	capped.Limit = 2
	wire := delegated(t, fx, "agent-1", capped)
	_, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	if err == nil {
		t.Fatal("a spend under a sealed limit below the ceiling must refuse")
	}

	ceiling := strconv.Itoa(fx.f.bounds.MaxRowsPerLeg)
	body := clientBody(t, err)
	if strings.Contains(body, ceiling) {
		t.Fatalf("the client body names the operator's per-leg ceiling (%s): %s", ceiling, body)
	}
}
