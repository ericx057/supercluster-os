package mysql

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const myPolicyDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: mysql_prod
        reason: blocked
    sources:
      mysql_prod:
        operations:
          - verb: write
            tables: [orders]
`

type myNopConsole struct{}

func (myNopConsole) Submit(_ context.Context, _ policy.ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}
func (myNopConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (myNopConsole) DecideResolved(_ context.Context, _, _ string, _ policy.Resolution) error {
	return nil
}
func (myNopConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

type myNopSink struct{}

func (myNopSink) OnDecision(_ context.Context, _ policy.PolicyDecisionEvent) error { return nil }

func myBuildService(t *testing.T, yaml string) *policy.Service {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := policy.NewFakeClock(time.Date(2026, 7, 17, 12, 0, 0, 0, time.UTC))
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	bundle := policy.NewBundleFromPolicy("acme", pol.AssignRuleIDs(), []byte(yaml), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env), policy.WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(policy.NewApprovalBridge(myNopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(myNopSink{}, nil, nil, nil, clk)),
		policy.WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := policy.Canonicalise([]byte(yaml))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func myFinanceCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

func TestMySQL_Txn_GatedByPolicy(t *testing.T) {
	t.Parallel()

	cfg := baseTxnCfg()
	cfg.Gate = policy.NewGate(myBuildService(t, myPolicyDenyYAML))
	cfg.PolicyCaller = myFinanceCaller()
	cfg.PolicySource = "mysql_prod"

	conn := newTxnRecordingConn()
	a, mc := makeTxnAdapter(t, cfg, conn, 1)

	ran := false
	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		ran = true
		return nil
	})

	if err == nil {
		t.Fatal("Transaction: expected denial, got nil")
	}
	if ce, ok := err.(*core.Error); !ok || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("Transaction: want PERMISSION_DENIED, got %v", err)
	}
	if ran {
		t.Error("Transaction closure ran despite a denying gate")
	}
	if conn.tx != nil && conn.tx.commitCalls != 0 {
		t.Errorf("commit calls: want 0 on denial, got %d", conn.tx.commitCalls)
	}
}

func TestMySQL_Txn_NilGate_PreservesLegacyBehaviour(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 1)

	ran := false
	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		ran = true
		return nil
	})
	if err != nil {
		t.Fatalf("legacy Transaction (nil gate): unexpected error: %v", err)
	}
	if !ran {
		t.Fatal("legacy Transaction (nil gate): closure did not run")
	}
}
