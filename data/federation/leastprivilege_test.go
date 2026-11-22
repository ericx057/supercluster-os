package federation

import (
	"context"
	"strings"
	"testing"

	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type staticRoles map[string]string

func (s staticRoles) Role(agentID string) (string, bool) {
	r, ok := s[agentID]
	return r, ok
}

func bootDeps() LegDeps {
	return LegDeps{Caller: policy.Caller{
		AgentID:  "data-gateway",
		Role:     "gateway_read",
		TenantID: "acme",
		IssuedBy: "data-gateway",
	}}
}

func TestLegCaller_NoResolverKeepsTheBootRole(t *testing.T) {
	p := agent.Principal{AgentID: "agent-7", Tenant: "acme"}

	got, err := legCaller(context.Background(), Governors{}, p, bootDeps())
	if err != nil {
		t.Fatalf("legCaller: %v", err)
	}
	if got.Role != "gateway_read" {
		t.Fatalf("role = %q, want the boot-time role", got.Role)
	}
}

func TestLegCaller_AlwaysCarriesTheCallingAgent(t *testing.T) {
	p := agent.Principal{AgentID: "agent-7", Tenant: "acme"}

	got, err := legCaller(context.Background(), Governors{}, p, bootDeps())
	if err != nil {
		t.Fatalf("legCaller: %v", err)
	}
	if got.AgentID != "agent-7" {
		t.Fatalf("agent = %q, want the calling agent, not the gateway's own identity", got.AgentID)
	}
}

func TestLegCaller_TwoAgentsResolveToDifferentRoles(t *testing.T) {
	g := Governors{Roles: staticRoles{"agent-a": "analyst", "agent-b": "auditor"}}

	a, err := legCaller(context.Background(), g, agent.Principal{AgentID: "agent-a", Tenant: "acme"}, bootDeps())
	if err != nil {
		t.Fatalf("legCaller(a): %v", err)
	}
	b, err := legCaller(context.Background(), g, agent.Principal{AgentID: "agent-b", Tenant: "acme"}, bootDeps())
	if err != nil {
		t.Fatalf("legCaller(b): %v", err)
	}
	if a.Role == b.Role {
		t.Fatalf("both agents evaluated as %q — the grant is still all-agents-or-none", a.Role)
	}
	if a.Role != "analyst" || b.Role != "auditor" {
		t.Fatalf("roles = %q / %q, want analyst / auditor", a.Role, b.Role)
	}
}

func TestLegCaller_AnUnnamedAgentIsDenied(t *testing.T) {
	g := Governors{Roles: staticRoles{"agent-a": "analyst"}}

	_, err := legCaller(context.Background(), g, agent.Principal{AgentID: "agent-stranger", Tenant: "acme"}, bootDeps())
	if err == nil {
		t.Fatal("an agent with no declared role was admitted")
	}
	if got := err.Error(); !strings.Contains(got, string(policy.ReasonMissingRole)) {
		t.Fatalf("deny reason = %q, want it to name %s", got, policy.ReasonMissingRole)
	}
}

func TestLegCaller_TenantComesFromThePrincipal(t *testing.T) {
	got, err := legCaller(context.Background(), Governors{}, agent.Principal{AgentID: "a", Tenant: "globex"}, bootDeps())
	if err != nil {
		t.Fatalf("legCaller: %v", err)
	}
	if got.TenantID != "globex" {
		t.Fatalf("tenant = %q, want the principal's", got.TenantID)
	}
}

func TestLegCaller_AnEmptyPrincipalLeavesTheBootIdentity(t *testing.T) {
	got, err := legCaller(context.Background(), Governors{}, agent.Principal{}, bootDeps())
	if err != nil {
		t.Fatalf("legCaller: %v", err)
	}
	if got.AgentID != "data-gateway" || got.TenantID != "acme" {
		t.Fatalf("boot identity was blanked by an empty principal: %+v", got)
	}
}

const twoRoleYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
  auditor:
    sources:
      ledger:
        operations:
          - verb: read
            tables: [entries]
`

func TestExecuteLeg_TheGateSeesTheCallingAgentsRole(t *testing.T) {
	gate, svc := buildGate(t, twoRoleYAML)
	ad := &countingAdapter{}

	g := Governors{
		Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t),
		Roles: staticRoles{"agent-analyst": "analyst", "agent-auditor": "auditor"},
	}

	d := testDeps(ad)
	d.Caller = policy.Caller{AgentID: "data-gateway", Role: "unused_boot_role", TenantID: "acme"}

	allowed := agent.Principal{AgentID: "agent-analyst", Tenant: "acme",
		Scope: agent.Scope{Sources: []string{"crm"}}}
	if _, err := executeLeg(context.Background(), g, allowed, testLeg(), d, 100); err != nil {
		t.Fatalf("the agent whose role grants this read was refused: %v", err)
	}

	refused := agent.Principal{AgentID: "agent-auditor", Tenant: "acme",
		Scope: agent.Scope{Sources: []string{"crm"}}}
	if _, err := executeLeg(context.Background(), g, refused, testLeg(), d, 100); err == nil {
		t.Fatal("an agent whose role does not grant this read was allowed; the gate is not seeing the resolved role")
	}
}

func TestExecuteLeg_AnUnnamedAgentNeverReachesTheAdapter(t *testing.T) {
	gate, svc := buildGate(t, twoRoleYAML)
	ad := &countingAdapter{}

	g := Governors{
		Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t),
		Roles: staticRoles{"agent-analyst": "analyst"},
	}
	stranger := agent.Principal{AgentID: "agent-stranger", Tenant: "acme",
		Scope: agent.Scope{Sources: []string{"crm"}}}

	if _, err := executeLeg(context.Background(), g, stranger, testLeg(), testDeps(ad), 100); err == nil {
		t.Fatal("an agent with no declared role was served")
	}
	if n := ad.streamCalls.Load(); n != 0 {
		t.Fatalf("the adapter was opened %d times for an unauthorised agent", n)
	}
}
