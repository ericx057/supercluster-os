package bigquery_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func bqBuildServiceMismatchTenant(t *testing.T, yaml string) *policy.Service {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := policy.NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	bundle := policy.NewBundleFromPolicy("acme", bqMustParsePolicy(t, yaml), []byte(yaml), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env), policy.WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	bridge := policy.NewApprovalBridge(bqNopConsole{}, clk)
	auditor := policy.NewAuditor(bqNopSink{}, nil, nil, nil, clk)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(bridge),
		policy.WithServiceAuditor(auditor),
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
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "other_tenant", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func TestBQAdapterDirectives_FailsClosedOnDirectiveMismatch_RowFilterOnly(t *testing.T) {
	t.Parallel()

	svc := bqBuildServiceMismatchTenant(t, bqDirRowFilterYAML)
	drv := readyDriver()
	drv.fetchChunk = bqTwoTenantChunk()
	rec := newPolicyGateRecordingDriver(drv)
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"tenant_id", "name"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (fail-closed), got nil — rows returned unfiltered")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Query: code = %v, want FEATURE_DISABLED (fail-closed on directive mismatch)", ce.Code)
	}
	if got := len(rec.submits()); got != 0 {
		t.Errorf("SubmitJob calls = %d, want 0 (fail closed before job submit)", got)
	}
}
