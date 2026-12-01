package gateway

import (
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

// An operator token (empty AgentID) becomes the All-scope operator. An agent token bound
// to another tenant is denied, as is one whose principal fails Validate.
func AgentPrincipal(gp Principal, tenant string) (agent.Principal, error) {
	if gp.AgentID == "" {
		if gp.Tenant != "" && gp.Tenant != tenant {
			return agent.Principal{}, core.New(core.PERMISSION_DENIED, "operator token tenant mismatch")
		}
		return agent.Principal{Tenant: tenant, Scope: agent.Scope{All: true}}, nil
	}
	if gp.Tenant != tenant {
		return agent.Principal{}, core.New(core.PERMISSION_DENIED, "agent token tenant mismatch")
	}
	p := agent.Principal{
		Tenant:          tenant,
		AgentID:         gp.AgentID,
		ParentWorkflow:  gp.ParentWorkflow,
		ParentAgentID:   gp.ParentAgentID,
		RootAgentID:     gp.RootAgentID,
		DelegationDepth: gp.DelegationDepth,
		Scope:           agent.Scope{Sources: append([]string(nil), gp.ScopeSources...)},
		Budget:          agent.Budget{RequestsPerMin: gp.BudgetRPM, MaxCostUnits: gp.BudgetCost},
		Class:           agent.Class(gp.Class),
		Channel:         gp.Channel,
		Owner:           gp.Owner,
	}
	if p.Class == "" {
		p.Class = agent.ClassBatch
	}
	if err := p.Validate(); err != nil {
		return agent.Principal{}, core.New(core.PERMISSION_DENIED, err.Error())
	}
	return p, nil
}
