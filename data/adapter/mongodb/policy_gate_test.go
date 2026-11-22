package mongodb

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const mongoPolicyDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: mongo_prod
        reason: blocked
    sources:
      mongo_prod:
        operations:
          - verb: read
            tables: [orders]
`

const mongoPolicyRowFilterYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      mongo_prod:
        operations:
          - verb: read
            tables: [orders]
            row_filter: "row['tenant_id'] == 'acme'"
`

type mongoNopConsole struct{}

func (mongoNopConsole) Submit(_ context.Context, _ policy.ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}
func (mongoNopConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (mongoNopConsole) DecideResolved(_ context.Context, _, _ string, _ policy.Resolution) error {
	return nil
}
func (mongoNopConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

type mongoNopSink struct{}

func (mongoNopSink) OnDecision(_ context.Context, _ policy.PolicyDecisionEvent) error { return nil }

func mongoBuildService(t *testing.T, yaml string) *policy.Service {
	t.Helper()
	return mongoBuildServiceFor(t, yaml, "acme")
}

func mongoBuildServiceFor(t *testing.T, yaml, publishTenant string) *policy.Service {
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
		policy.WithServiceApprovals(policy.NewApprovalBridge(mongoNopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(mongoNopSink{}, nil, nil, nil, clk)),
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

func mongoFinanceCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

func newGatedAdapter(t *testing.T, svc *policy.Service) (*MongoDBAdapter, core.Connection) {
	t.Helper()
	drv := &fakeDriver{}
	var opts []AdapterOption
	if svc != nil {
		opts = append(opts,
			WithPolicyGate(policy.NewGate(svc)),
			WithPolicyService(svc),
			WithPolicyCaller(mongoFinanceCaller()),
			WithPolicySource("mongo_prod"),
		)
	}
	a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{}, opts...)
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s",
		Options: map[string]string{
			"host":              "127.0.0.1",
			"database":          "appdb",
			"statement_timeout": "20s",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func ordersMatchLimit() core.Aggregation {
	return core.Aggregation{
		Source: "s", Target: "orders",
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpMatch, Values: map[string]core.FilterValue{
				"tenant": core.NewStringFilterValue("acme"),
			}},
			{Op: core.AggregationOpLimit, N: 10},
		},
	}
}

func assertCoreCode(t *testing.T, err error, want core.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *core.Error{%v}, got nil", want)
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != want {
		t.Fatalf("error code = %v, want %v", ce.Code, want)
	}
}

func TestAggregateGatedByPolicy(t *testing.T) {
	t.Parallel()
	svc := mongoBuildService(t, mongoPolicyDenyYAML)
	a, conn := newGatedAdapter(t, svc)

	_, err := a.Aggregate(context.Background(), conn, ordersMatchLimit())
	assertCoreCode(t, err, core.PERMISSION_DENIED)
}

func TestAggregateDeniesWhenRowFilterMandated(t *testing.T) {
	t.Parallel()
	svc := mongoBuildService(t, mongoPolicyRowFilterYAML)
	a, conn := newGatedAdapter(t, svc)

	_, err := a.Aggregate(context.Background(), conn, ordersMatchLimit())
	assertCoreCode(t, err, core.FEATURE_DISABLED)
}

func TestTransactionGatedByPolicy(t *testing.T) {
	t.Parallel()
	svc := mongoBuildService(t, mongoPolicyDenyYAML)
	a, conn := newGatedAdapter(t, svc)

	ran := false
	err := a.Transaction(context.Background(), conn, func(context.Context, core.Connection) error {
		ran = true
		return nil
	})
	if err == nil {
		t.Fatal("Transaction: expected denial, got nil")
	}
	if ran {
		t.Error("Transaction closure ran despite a denying gate")
	}
}

func TestGateOptional_NilGate_PreservesLegacyBehaviour(t *testing.T) {
	t.Parallel()
	a, conn := newGatedAdapter(t, nil)

	if _, err := a.Aggregate(context.Background(), conn, ordersMatchLimit()); err != nil {
		t.Fatalf("legacy Aggregate (nil gate): unexpected error: %v", err)
	}
	if err := a.Transaction(context.Background(), conn, func(context.Context, core.Connection) error {
		return nil
	}); err != nil {
		t.Fatalf("legacy Transaction (nil gate): unexpected error: %v", err)
	}
}
