package dynamodb_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const dynPolicyDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: dynamo_prod
        reason: blocked
    sources:
      dynamo_prod:
        operations:
          - verb: write
            tables: [orders]
`

type dynNopConsole struct{}

func (dynNopConsole) Submit(_ context.Context, _ policy.ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}
func (dynNopConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (dynNopConsole) DecideResolved(_ context.Context, _, _ string, _ policy.Resolution) error {
	return nil
}
func (dynNopConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

type dynNopSink struct{}

func (dynNopSink) OnDecision(_ context.Context, _ policy.PolicyDecisionEvent) error { return nil }

func dynBuildService(t *testing.T, yaml string) *policy.Service {
	t.Helper()
	return dynBuildServiceFor(t, yaml, "acme")
}

func dynBuildServiceFor(t *testing.T, yaml, publishTenant string) *policy.Service {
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
		policy.WithServiceApprovals(policy.NewApprovalBridge(dynNopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(dynNopSink{}, nil, nil, nil, clk)),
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
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", publishTenant, "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func dynFinanceCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

func dynGatedAdapter(t *testing.T, svc *policy.Service) (*dyn.DynamoDBAdapter, core.Connection) {
	t.Helper()
	drv := newTxCountingDriver()
	drv.RegisterTable(dyn.TableDescription{
		TableName:   "Orders",
		TableStatus: "ACTIVE",
		KeySchema:   []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})
	var opts []dyn.AdapterOption
	if svc != nil {
		opts = append(opts,
			dyn.WithPolicyGate(policy.NewGate(svc)),
			dyn.WithPolicyCaller(dynFinanceCaller()),
			dyn.WithPolicySource("dynamo_prod"),
		)
	}
	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{}, opts...)
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "Orders",
			"pk_Orders": "id",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func TestDynamo_Txn_GatedByPolicy(t *testing.T) {
	t.Parallel()
	a, conn := dynGatedAdapter(t, dynBuildService(t, dynPolicyDenyYAML))

	ran := false
	err := a.Transaction(context.Background(), conn, func(_ context.Context, _ core.Connection) error {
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
}

func TestDynamo_Txn_NilGate_PreservesLegacyBehaviour(t *testing.T) {
	t.Parallel()
	a, conn := dynGatedAdapter(t, nil)

	ran := false
	err := a.Transaction(context.Background(), conn, func(_ context.Context, _ core.Connection) error {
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
