package policy

import (
	"context"
	"testing"
	"time"
)

const subagentApprovalYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            approval_required:
              - caller.agent_id == "copilot"
`

func TestEngine_SubagentIsBoundByItsRootsAgentRules(t *testing.T) {
	for _, tt := range []struct {
		name         string
		caller       Caller
		wantApproval bool
	}{
		{"the root itself", Caller{AgentID: "copilot", Role: "finance_agent", TenantID: "acme"}, true},
		{"a subagent of the root", Caller{AgentID: "sub-1", RootAgentID: "copilot", Role: "finance_agent", TenantID: "acme"}, true},
		{"an unrelated agent", Caller{AgentID: "other", Role: "finance_agent", TenantID: "acme"}, false},
		{"a subagent of an unrelated root", Caller{AgentID: "sub-2", RootAgentID: "other", Role: "finance_agent", TenantID: "acme"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bridge := &stubApproval{id: "a"}
			eng := approvalGateEngine(t, subagentApprovalYAML, true, bridge)
			if _, err := eng.Evaluate(context.Background(), defaultOp(), tt.caller); err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if got := bridge.calls.Load() == 1; got != tt.wantApproval {
				t.Fatalf("approval requested = %v, want %v", got, tt.wantApproval)
			}
		})
	}
}

func TestCaller_PolicyAgentIDBindsEveryAgentRule(t *testing.T) {
	child := Caller{AgentID: "sub-1", RootAgentID: "copilot"}
	if got := callerToMap(child)["agent_id"]; got != "copilot" {
		t.Fatalf("CEL caller.agent_id = %v, want the root", got)
	}
	if got, _ := callerAttr(child, "agent_id"); got != "copilot" {
		t.Fatalf("row_filter caller.agent_id = %q, want the root", got)
	}
	grant := OperationRule{GrantID: "g1", GrantAgentID: "copilot", GrantExpiresAt: time.Now().Add(time.Hour)}
	if !grantRuleApplies(grant, child, time.Now()) {
		t.Fatal("a grant for the root must reach its subagent")
	}
	grant.GrantAgentID = "other"
	if grantRuleApplies(grant, child, time.Now()) {
		t.Fatal("a grant for another agent must not reach this subagent")
	}
	if (Caller{AgentID: "copilot"}).PolicyAgentID() != "copilot" {
		t.Fatal("a direct agent is its own policy subject")
	}
}
