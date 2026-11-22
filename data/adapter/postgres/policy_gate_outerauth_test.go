package postgres

import (
	"context"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const pgPolicyApprovalReadYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            approval_required:
              - op.verb == "read"
`

type pgRecordingApproval struct {
	mu      sync.Mutex
	callers []policy.Caller
}

func (s *pgRecordingApproval) RequestApproval(_ context.Context, _ policy.Operation, c policy.Caller, _ []string) (string, *policy.Resolution, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.callers = append(s.callers, c)
	return "appr_inner", nil, nil
}

func TestRunGate_OuterAuthorizedReadIsNotReApproved(t *testing.T) {
	t.Parallel()
	bridge := &pgRecordingApproval{}
	svc := pgBuildService(t, pgPolicyApprovalReadYAML, policy.WithApprovalBridge(bridge))
	boot := policy.Caller{AgentID: "data-gateway", Role: "finance_agent", TenantID: "acme"}
	a, drv := pgMakeAdapterWithGate(t, svc, boot)
	pc := pgConnectAndGet(t, a)
	q := core.Query{Operation: core.OperationSelect, Target: "accounts"}

	if _, err := a.Query(context.Background(), pc, q); err == nil {
		t.Fatal("an unauthorized read must still require approval")
	}
	if len(bridge.callers) != 1 || bridge.callers[0].AgentID != "data-gateway" {
		t.Fatalf("unauthorized read approvals = %+v", bridge.callers)
	}

	real := policy.Caller{AgentID: "agent-7", Role: "finance_agent", TenantID: "acme", Channel: "mcp"}
	ctx := policy.WithAuthorizedRead(context.Background(), real,
		policy.Operation{Verb: policy.VerbRead, Source: "pg_prod", Table: "accounts"})
	if _, err := a.Query(ctx, pc, q); err != nil {
		t.Fatalf("outer-authorized read: %v", err)
	}
	if len(bridge.callers) != 1 {
		t.Fatalf("the inner gate filed a second approval: %+v", bridge.callers)
	}
	if sc := drv.lastConn(); sc == nil || len(sc.querySQLs) == 0 {
		t.Fatal("the authorized read never reached the driver")
	}

	ghost := policy.WithAuthorizedRead(context.Background(),
		policy.Caller{AgentID: "agent-7", Role: "ghost", TenantID: "acme"},
		policy.Operation{Verb: policy.VerbRead, Source: "pg_prod", Table: "accounts"})
	if _, err := a.Query(ghost, pc, q); err == nil {
		t.Fatal("an out-of-scope caller was served on an outer marker")
	}
}
