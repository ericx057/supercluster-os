package gateway

import (
	"errors"
	"testing"
	"time"
)

func TestValidateAgentClaims(t *testing.T) {
	now := time.Now().Unix()
	tests := []struct {
		name    string
		c       jwtClaims
		wantErr error
	}{
		{"operator token (no agent_id) skips agent rules", jwtClaims{Sub: "op"}, nil},
		{"agent without exp denied", jwtClaims{AgentID: "a1", Iat: now, ScopeSources: []string{"s"}}, ErrAgentTokenNoExpiry},
		{"agent without iat denied", jwtClaims{AgentID: "a1", Exp: now + 60, ScopeSources: []string{"s"}}, ErrAgentTokenNoIat},
		{"agent ttl over ceiling denied", jwtClaims{AgentID: "a1", Iat: now, Exp: now + 2*3600, ScopeSources: []string{"s"}}, ErrAgentTokenTTLTooLong},
		{"agent without scope denied", jwtClaims{AgentID: "a1", Iat: now, Exp: now + 60}, ErrAgentTokenNoScope},
		{"valid agent token passes", jwtClaims{AgentID: "a1", Iat: now, Exp: now + 60, ScopeSources: []string{"s"}}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateAgentClaims(tt.c)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestPrincipalFromClaims_CopiesAgentFields(t *testing.T) {
	c := jwtClaims{
		Sub: "sub", Tenant: "acme", AgentID: "a1", ParentWorkflow: "wf-9", JTI: "j-1",
		ScopeSources: []string{"tickets"}, BudgetRPM: 30, BudgetCost: 500, Class: "interactive",
	}
	p := principalFromClaims(c)
	if p.AgentID != "a1" || p.ParentWorkflow != "wf-9" || p.JTI != "j-1" ||
		len(p.ScopeSources) != 1 || p.ScopeSources[0] != "tickets" ||
		p.BudgetRPM != 30 || p.BudgetCost != 500 || p.Class != "interactive" {
		t.Fatalf("principal fields not carried: %+v", p)
	}
	c.ScopeSources[0] = "mutated"
	if p.ScopeSources[0] != "tickets" {
		t.Fatal("ScopeSources must be a defensive copy")
	}
}
