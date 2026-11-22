package federation

import (
	"context"
	"errors"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func delegatedFrom(t *testing.T, pf parcelFixture, issuer agent.Principal, q FederatedQuery) string {
	t.Helper()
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

func spendFixture(t *testing.T) parcelFixture {
	t.Helper()
	return newParcelFixtureWithBounds(t, parcelTwoSourceYAML,
		a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent))
}

func testAdmission(t *testing.T) *admission.Controller {
	t.Helper()
	adm, err := admission.NewController(admission.Limits{
		DefaultAgentRPM: 1000, DefaultAgentCost: 1000, SwarmRPM: 1000,
		DefaultBackendRPM: 1000, CostTTL: time.Minute, ReplicaShare: 1,
	}, time.Now)
	if err != nil {
		t.Fatalf("admission: %v", err)
	}
	return adm
}

func costExhausted(adm *admission.Controller, agentID string) bool {
	return adm.AdmitAgent(agent.Principal{
		Tenant: "acme", AgentID: agentID,
		Scope:  agent.Scope{Sources: []string{"crm"}},
		Budget: agent.Budget{RequestsPerMin: 1000, MaxCostUnits: 1},
	}) != nil
}

func TestSpend_ChargedToTheProposerNotTheService(t *testing.T) {
	pf := spendFixture(t)
	wire := delegated(t, pf, "agent-1", crmQuery())

	adm := testAdmission(t)
	pf.f.gov.Admission = adm

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
		t.Fatalf("Spend: %v", err)
	}

	if !costExhausted(adm, "agent-1") {
		t.Fatal("the spend's read cost must land on the proposer's ledger")
	}
	if costExhausted(adm, svcAgent) {
		t.Fatal("the spend's read cost must NOT land on the service's ledger")
	}
}

func TestSpend_MovementAuditAttributesTheProposer(t *testing.T) {
	pf := spendFixture(t)
	sink := pf.f.prov.Audit.(*audit.InMemSink)

	issuer := agentPrincipal("agent-1", "crm", "hr")
	issuer.ParentWorkflow = "swarm-A"
	wire := delegatedFrom(t, pf, issuer, crmQuery())

	before := len(movementEnvelopes(sink.All()))
	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
		t.Fatalf("Spend: %v", err)
	}
	envs := movementEnvelopes(sink.All())
	if len(envs) != before+1 {
		t.Fatalf("one movement envelope per spend, got %d new", len(envs)-before)
	}
	got := envs[len(envs)-1]
	if got.AgentID != "agent-1" {
		t.Fatalf("spend audit must attribute the proposer, got %q", got.AgentID)
	}
	if got.ParentWorkflow != "swarm-A" {
		t.Fatalf("spend audit must attribute the proposer's cohort, got %q", got.ParentWorkflow)
	}
}

func TestSpend_AttributionSwapRequiresTheServiceCaller(t *testing.T) {
	pf := spendFixture(t)

	issuer := agentPrincipal("agent-b", "crm", "hr")
	parent, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	wire, err := pf.f.Delegate(context.Background(), issuer, []string{parent}, "agent-a")
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}

	adm := testAdmission(t)
	pf.f.gov.Admission = adm

	if _, err := pf.f.Spend(context.Background(), agentPrincipal("agent-a", "crm", "hr"),
		crmSpend(wire, "agent-b")); err != nil {
		t.Fatalf("the bearer's own spend must succeed: %v", err)
	}

	if !costExhausted(adm, "agent-a") {
		t.Fatal("a non-service caller's spend must be charged to ITSELF")
	}
	if costExhausted(adm, "agent-b") {
		t.Fatal("laundering: agent-a's read was charged to agent-b's ledger")
	}
}

func TestSpend_FloorExemptionKeysOnTheCallerNotTheAttribution(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted,
		a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent))

	holder := agentPrincipal("agent-1", "crm", "hr")
	q := FederatedQuery{Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"name"}}}}
	wire, err := fx.f.Issue(context.Background(), holder, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := fx.f.Open(context.Background(), holder, wire); err == nil {
		t.Fatal("the proposer must not be able to SEE data above the floor")
	}

	child, err := fx.f.Delegate(context.Background(), holder, []string{wire}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	res, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(child, "agent-1"))
	if err != nil {
		t.Fatalf("the service must be able to USE the same data: %v", err)
	}
	if res.RowCount == 0 {
		t.Fatal("a spend above the floor must still replay the read")
	}
}

func TestSpend_ProposerHoldingItsOwnWireIsStillNotTheBearer(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wire := delegated(t, pf, "agent-1", crmQuery())

	_, err := pf.f.Spend(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Message != parcelFloorMessage {
		t.Fatalf("refusal %q must be the uniform refusal %q", err, parcelFloorMessage)
	}
}

func TestSpend_MetersTheProposersCeilingNotTheServices(t *testing.T) {
	proposer := agentPrincipal("agent-1", "crm", "hr")
	for _, tt := range []struct {
		name        string
		assertedMax int64
		wantRefused bool
	}{
		{"the proposer's own budget is exhausted", 5, true},
		{"the proposer is inside its own budget", 50, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pf := spendFixture(t)
			wire := delegated(t, pf, "agent-1", crmQuery())
			adm := testAdmission(t)
			pf.f.gov.Admission = adm
			adm.ChargeCost(proposer, 5)

			req := crmSpend(wire, "agent-1")
			req.BudgetCost = tt.assertedMax
			req.BudgetRPM = 1000

			_, err := pf.f.Spend(context.Background(), svcPrincipal(), req)
			if !tt.wantRefused {
				if err != nil {
					t.Fatalf("Spend: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("a spend by a cost-exhausted proposer must be refused")
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
				t.Fatalf("want RATE_LIMITED, got %v", err)
			}
			if costExhausted(adm, svcAgent) {
				t.Fatal("the refusal must come off the proposer's ledger, not the service's")
			}
		})
	}
}
