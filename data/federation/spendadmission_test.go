package federation

import (
	"context"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func spendRPMFixture(t *testing.T, serviceRPM int) parcelFixture {
	t.Helper()
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent)
	b.A2AServiceRPM = serviceRPM
	return newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
}

func spendLimits(t *testing.T, swarmRPM, agentRPM int) *admission.Controller {
	t.Helper()
	frozen := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Minute).Add(30 * time.Second)
	c, err := admission.NewController(admission.Limits{
		DefaultAgentRPM: agentRPM, DefaultAgentCost: 1 << 40, SwarmRPM: swarmRPM,
		DefaultBackendRPM: 1_000_000, CostTTL: time.Hour, ReplicaShare: 1,
	}, func() time.Time { return frozen })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func proposerWire(t *testing.T, pf parcelFixture, agentID, workflow string) string {
	t.Helper()
	issuer := agentPrincipal(agentID, "crm", "hr")
	issuer.ParentWorkflow = workflow
	return delegatedFrom(t, pf, issuer, crmQuery())
}

func newDenials(before, after admission.Stats) map[string]int64 {
	out := map[string]int64{}
	for k, v := range after.Denials {
		if d := v - before.Denials[k]; d > 0 {
			out[k] = d
		}
	}
	return out
}

func TestSpend_OneAgentsVolumeDoesNotDenyAnother(t *testing.T) {
	pf := spendRPMFixture(t, 1000)
	wireA := proposerWire(t, pf, "agent-A", "swarm-A")
	wireB := proposerWire(t, pf, "agent-B", "swarm-B")

	adm := spendLimits(t, 10, 1000)
	pf.f.gov.Admission = adm

	for i := 0; i < 25; i++ {
		_, _ = pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wireA, "agent-A"))
	}
	if got := adm.Stats().Denials["swarm_rate_exceeded"]; got == 0 {
		t.Fatal("setup: A's volume must exceed a swarm ceiling, or this test proves nothing")
	}

	before := adm.Stats()
	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wireB, "agent-B")); err != nil {
		t.Fatalf("agent-B's spend must survive agent-A's volume: %v", err)
	}
	if d := newDenials(before, adm.Stats()); len(d) != 0 {
		t.Fatalf("B's spend hit a shared window: %v", d)
	}
}

func TestSpend_ServiceFloodIsStillDenied(t *testing.T) {
	pf := spendRPMFixture(t, 3)
	wires := []string{
		proposerWire(t, pf, "agent-1", "swarm-1"),
		proposerWire(t, pf, "agent-2", "swarm-2"),
		proposerWire(t, pf, "agent-3", "swarm-3"),
		proposerWire(t, pf, "agent-4", "swarm-4"),
	}
	adm := spendLimits(t, 1000, 1000)
	pf.f.gov.Admission = adm

	for i, w := range wires {
		_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(w, "agent-"+string(rune('1'+i))))
		if i < 3 {
			if err != nil {
				t.Fatalf("spend %d under a 3 RPM service ceiling must succeed: %v", i, err)
			}
			continue
		}
		wantCode(t, err, core.RATE_LIMITED)
	}
	if got := adm.Stats().Denials["service_rate_exceeded"]; got != 1 {
		t.Fatalf("the flood must be refused by the SERVICE window, got %v", adm.Stats().Denials)
	}
}

func TestSpend_ServiceCeilingComposesWithTheTokenCeiling(t *testing.T) {
	for _, tc := range []struct {
		name              string
		serviceRPM, token int
	}{
		{"token is lower", 1000, 2},
		{"operator knob is lower", 2, 1000},
		{"token declares none", 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pf := spendRPMFixture(t, tc.serviceRPM)
			wires := []string{
				proposerWire(t, pf, "agent-1", "swarm-1"),
				proposerWire(t, pf, "agent-2", "swarm-2"),
				proposerWire(t, pf, "agent-3", "swarm-3"),
			}
			adm := spendLimits(t, 1000, 1000)
			pf.f.gov.Admission = adm
			svc := svcPrincipal()
			svc.Budget = agent.Budget{RequestsPerMin: tc.token}

			for i, w := range wires {
				_, err := pf.f.Spend(context.Background(), svc, crmSpend(w, "agent-"+string(rune('1'+i))))
				if i < 2 {
					if err != nil {
						t.Fatalf("spend %d under an effective ceiling of 2 must succeed: %v", i, err)
					}
					continue
				}
				wantCode(t, err, core.RATE_LIMITED)
			}
			if got := adm.Stats().Denials["service_rate_exceeded"]; got != 1 {
				t.Fatalf("the LOWER of the two ceilings must bind, got %v", adm.Stats().Denials)
			}
		})
	}
}

func TestSpend_NonServiceCallerIsStillMeteredOnItsOwnWindow(t *testing.T) {
	pf := spendRPMFixture(t, 1000)
	issuer := agentPrincipal("agent-b", "crm", "hr")
	parent, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	wire, err := pf.f.Delegate(context.Background(), issuer, []string{parent}, "agent-a")
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}

	adm := spendLimits(t, 1000, 2)
	pf.f.gov.Admission = adm
	caller := agentPrincipal("agent-a", "crm", "hr")

	if _, err := pf.f.Spend(context.Background(), caller, crmSpend(wire, "agent-b")); err != nil {
		t.Fatalf("the bearer's own spend must succeed: %v", err)
	}
	_, second := pf.f.Spend(context.Background(), caller, crmSpend(wire, "agent-b"))
	wantCode(t, second, core.RATE_LIMITED)
	if got := adm.Stats().Denials["agent_rate_exceeded"]; got == 0 {
		t.Fatalf("an ordinary agent's spend must still consume its OWN agent window, got %v",
			adm.Stats().Denials)
	}
}

func TestSpend_AssertedRedeemerIsNeverMetered(t *testing.T) {
	pf := spendRPMFixture(t, 1000)
	wire := proposerWire(t, pf, "agent-1", "swarm-1")
	adm := spendLimits(t, 1000, 3)
	pf.f.gov.Admission = adm

	for i := 0; i < 8; i++ {
		_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "victim"))
		wantCode(t, err, core.PERMISSION_DENIED)
	}

	victim := agentPrincipal("victim", "crm")
	victim.ParentWorkflow = "victim-swarm"
	for i := 0; i < 3; i++ {
		if err := adm.AdmitAgent(victim); err != nil {
			t.Fatalf("the victim's own window must be untouched, denied at %d: %v", i, err)
		}
	}
}

func TestOpen_ServiceCallerIsStillMeteredOnTheSharedWindow(t *testing.T) {
	pf := spendRPMFixture(t, 1000)
	wire := proposerWire(t, pf, "agent-1", "swarm-1")
	adm := spendLimits(t, 1000, 1)
	pf.f.gov.Admission = adm
	if err := adm.AdmitAgent(svcPrincipal()); err != nil {
		t.Fatalf("setup: %v", err)
	}
	before := adm.Stats()

	_, err := pf.f.Open(context.Background(), svcPrincipal(), wire)
	wantCode(t, err, core.RATE_LIMITED)
	if d := newDenials(before, adm.Stats()); d["agent_rate_exceeded"] != 1 || len(d) != 1 {
		t.Fatalf("an Open must still consume the SHARED agent window, got %v", d)
	}
}

func TestSpend_ServiceWindowIsInertUntilConfigured(t *testing.T) {
	for _, tc := range []struct {
		name       string
		serviceRPM int
		wantDenial string
	}{
		{"unset: the service's agent window still binds", 0, "agent_rate_exceeded"},
		{"configured: the shared window is no longer consumed", 100, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pf := spendRPMFixture(t, tc.serviceRPM)
			wire := proposerWire(t, pf, "agent-1", "swarm-1")
			adm := spendLimits(t, 1000, 1)
			pf.f.gov.Admission = adm
			if err := adm.AdmitAgent(svcPrincipal()); err != nil {
				t.Fatalf("setup: %v", err)
			}
			before := adm.Stats()

			_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			if tc.wantDenial == "" {
				if err != nil {
					t.Fatalf("a configured service ceiling must take the spend off the shared window: %v", err)
				}
				return
			}
			wantCode(t, err, core.RATE_LIMITED)
			if d := newDenials(before, adm.Stats()); d[tc.wantDenial] != 1 || len(d) != 1 {
				t.Fatalf("want exactly one %s denial, got %v", tc.wantDenial, d)
			}
		})
	}
}
