package federation

import (
	"context"
	"errors"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func subagent() agent.Principal {
	p := agentPrincipal("sub-1", "crm")
	p.ParentAgentID, p.RootAgentID, p.DelegationDepth, p.ParentWorkflow = "copilot", "copilot", 1, "copilot"
	return p
}

type rolesByAgent map[string]string

func (r rolesByAgent) Role(id string) (string, bool) { role, ok := r[id]; return role, ok }

func TestLegCaller_SubagentIsEvaluatedAsItsRoot(t *testing.T) {
	c, err := legCaller(context.Background(), Governors{Roles: rolesByAgent{"copilot": "analyst"}}, subagent(), LegDeps{})
	if err != nil {
		t.Fatalf("legCaller: %v", err)
	}
	if c.AgentID != "sub-1" || c.RootAgentID != "copilot" || c.PolicyAgentID() != "copilot" || c.Role != "analyst" {
		t.Fatalf("caller = %+v", c)
	}
}

func TestDelegate_SubagentRefused(t *testing.T) {
	_, err := (&Federator{}).Delegate(context.Background(), subagent(), []string{"wire"}, "effects")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("got %v, want PERMISSION_DENIED", err)
	}
}
