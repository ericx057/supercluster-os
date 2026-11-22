package bigquery_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const bqPolicyAllowYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
          - verb: write
            tables: [events]
`

const bqPolicyDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: bq_prod
        reason: blocked
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const bqPolicyRateLimitYAML = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 1
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const bqPolicyApprovalYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: write
            tables: [events]
            approval_required:
              - op.verb == "write"
`

const bqPolicyConstraintTimeoutYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - op.verb == "read"
`

type bqStubApproval struct{ id string }

func (s *bqStubApproval) RequestApproval(_ context.Context, _ policy.Operation, _ policy.Caller, _ []string) (string, *policy.Resolution, error) {
	return s.id, nil, nil
}

type bqNopConsole struct{}

func (bqNopConsole) Submit(_ context.Context, _ policy.ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}

func (bqNopConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (bqNopConsole) DecideResolved(_ context.Context, _, _ string, _ policy.Resolution) error {
	return nil
}
func (bqNopConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

type bqNopSink struct{}

func (bqNopSink) OnDecision(_ context.Context, _ policy.PolicyDecisionEvent) error { return nil }

func bqBuildService(t *testing.T, yaml string, opts ...policy.EngineOption) *policy.Service {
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
	all := append([]policy.EngineOption{policy.WithCELEnv(env), policy.WithEngineClock(clk)}, opts...)
	eng, err := policy.NewEngine(bundle, all...)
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
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func bqMustParsePolicy(t *testing.T, yaml string) policy.Policy {
	t.Helper()
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return pol.AssignRuleIDs()
}

func bqFinanceCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

type policyGateRecordingDriver struct {
	*fakeBQDriver
	mu          sync.Mutex
	submitReqs  []bigquery.SubmitRequest
	dryRunReqs  []bigquery.SubmitRequest
	streamInsCs int
}

func newPolicyGateRecordingDriver(base *fakeBQDriver) *policyGateRecordingDriver {
	return &policyGateRecordingDriver{fakeBQDriver: base}
}

func (d *policyGateRecordingDriver) SubmitJob(ctx context.Context, req bigquery.SubmitRequest) (bigquery.JobHandle, error) {
	d.mu.Lock()
	d.submitReqs = append(d.submitReqs, req)
	d.mu.Unlock()
	return d.fakeBQDriver.SubmitJob(ctx, req)
}

func (d *policyGateRecordingDriver) DryRun(ctx context.Context, req bigquery.SubmitRequest) (bigquery.DryRunResult, error) {
	d.mu.Lock()
	d.dryRunReqs = append(d.dryRunReqs, req)
	d.mu.Unlock()
	return d.fakeBQDriver.DryRun(ctx, req)
}

func (d *policyGateRecordingDriver) StreamingInsert(ctx context.Context, ref bigquery.TableRef, rows []bigquery.Row) error {
	d.mu.Lock()
	d.streamInsCs++
	d.mu.Unlock()
	return d.fakeBQDriver.StreamingInsert(ctx, ref, rows)
}

func (d *policyGateRecordingDriver) submits() []bigquery.SubmitRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]bigquery.SubmitRequest, len(d.submitReqs))
	copy(out, d.submitReqs)
	return out
}

func (d *policyGateRecordingDriver) streamInsertCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.streamInsCs
}

func bqMakeAdapterWithGate(t *testing.T, svc *policy.Service, caller policy.Caller, drv bigquery.Driver) *bigquery.BigQueryAdapter {
	t.Helper()
	b := makeTestBase(t)
	cfg := validConfig()
	cfg.StreamingInsertsEnabled = true
	a, err := bigquery.NewAdapter(b, drv, cfg,
		bigquery.WithPolicyGate(policy.NewGate(svc)),
		bigquery.WithPolicyService(svc),
		bigquery.WithPolicyCaller(caller),
		bigquery.WithPolicySource("bq_prod"),
	)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	return a
}

func bqConnectAndGet(t *testing.T, a *bigquery.BigQueryAdapter) core.Connection {
	t.Helper()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "acme",
		SourceID:  "bq_prod",
		AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return conn
}

func readyDriver() *fakeBQDriver {
	return &fakeBQDriver{
		submitHandle: bigquery.JobHandle{JobID: "job-1", Project: "test-project", Location: "US"},
		pollState:    base.JobSucceeded,
	}
}

func TestBQAdapter_WithPolicyGate_AllowsQuery(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqPolicyAllowYAML)
	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
	if got := len(rec.submits()); got != 1 {
		t.Errorf("SubmitJob calls = %d, want 1", got)
	}
}

func TestBQAdapter_NoGate_ProceedsUnguarded(t *testing.T) {
	t.Parallel()

	rec := newPolicyGateRecordingDriver(readyDriver())
	b := makeTestBase(t)
	cfg := validConfig()
	a, err := bigquery.NewAdapter(b, rec, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query without gate: unexpected error: %v", err)
	}
	if got := len(rec.submits()); got != 1 {
		t.Errorf("SubmitJob calls = %d, want 1", got)
	}
}

func TestBQAdapter_Deny_ReturnsPermissionDenied_NoSubmit(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqPolicyDenyYAML)
	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("Query: expected PERMISSION_DENIED, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("Query: code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if got := len(rec.submits()); got != 0 {
		t.Errorf("SubmitJob calls = %d, want 0 on deny", got)
	}
}

func TestBQAdapter_RateLimited_ReturnsRateLimited(t *testing.T) {
	t.Parallel()

	clk := policy.NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := policy.NewRateLimiter(policy.WithRateLimiterClock(clk))
	svc := bqBuildService(t, bqPolicyRateLimitYAML,
		policy.WithRateLimiter(rl),
		policy.WithEngineClock(clk),
	)
	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("first Query: unexpected error: %v", err)
	}
	preSubmits := len(rec.submits())

	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("second Query: expected RATE_LIMITED, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("second Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("second Query: code = %v, want RATE_LIMITED", ce.Code)
	}
	if got := len(rec.submits()); got != preSubmits {
		t.Errorf("SubmitJob calls grew %d → %d on rate-limited call; expected unchanged",
			preSubmits, got)
	}
}

func TestBQAdapter_Write_ApprovalRequired_Blocks(t *testing.T) {
	t.Parallel()

	bridge := &bqStubApproval{id: "appr_bq_test"}
	svc := bqBuildService(t, bqPolicyApprovalYAML, policy.WithApprovalBridge(bridge))
	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "events",
		Record: map[string]core.FilterValue{
			"id":   core.NewStringFilterValue("e-1"),
			"name": core.NewStringFilterValue("Acme"),
		},
		IdempotencyKey: "idk-1",
	}

	_, err := a.Mutate(context.Background(), conn, m)
	if err == nil {
		t.Fatal("Mutate: expected APPROVAL_REQUIRED, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.APPROVAL_REQUIRED {
		t.Errorf("Mutate: code = %v, want APPROVAL_REQUIRED", ce.Code)
	}
	if !strings.Contains(ce.Message, "appr_bq_test") {
		t.Errorf("Mutate: Message = %q, want it to surface the approval ID", ce.Message)
	}
	if got := rec.streamInsertCount(); got != 0 {
		t.Errorf("StreamingInsert calls = %d, want 0 (write blocked)", got)
	}
}

func TestBQAdapter_PolicyTimeout_FallsThroughTo_POLICY_TIMEOUT(t *testing.T) {
	t.Parallel()

	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(1 * time.Nanosecond))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	pol, err := policy.Parse([]byte(bqPolicyConstraintTimeoutYAML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy("acme", pol, []byte(bqPolicyConstraintTimeoutYAML), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := policy.NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(policy.NewApprovalBridge(bqNopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(bqNopSink{}, nil, nil, nil, clk)),
		policy.WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := policy.Canonicalise([]byte(bqPolicyConstraintTimeoutYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err = a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("Query: expected POLICY_TIMEOUT, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.POLICY_TIMEOUT {
		t.Errorf("Query: code = %v, want POLICY_TIMEOUT", ce.Code)
	}
	if got := len(rec.submits()); got != 0 {
		t.Errorf("SubmitJob calls = %d, want 0 on POLICY_TIMEOUT", got)
	}
}

func TestBQAdapter_Mutate_Deny_BlocksDriver(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqPolicyDenyYAML)
	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	m := core.Mutation{
		Verb:           core.MutationVerbInsert,
		Target:         "events",
		Record:         map[string]core.FilterValue{"id": core.NewStringFilterValue("e-1")},
		IdempotencyKey: "idk-1",
	}

	_, err := a.Mutate(context.Background(), conn, m)
	if err == nil {
		t.Fatal("Mutate: expected PERMISSION_DENIED, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("Mutate: code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if got := rec.streamInsertCount(); got != 0 {
		t.Errorf("StreamingInsert calls = %d, want 0 on deny", got)
	}
}

const bqPolicyCallerRoleConstraintYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - caller.role == "finance_agent"
`

func TestBQAdapter_CallerPropagation_DrivesCELConstraint(t *testing.T) {
	t.Parallel()

	svcMatch := bqBuildService(t, bqPolicyCallerRoleConstraintYAML)
	matched := policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
	recMatch := newPolicyGateRecordingDriver(readyDriver())
	aMatch := bqMakeAdapterWithGate(t, svcMatch, matched, recMatch)
	connMatch := bqConnectAndGet(t, aMatch)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := aMatch.Query(context.Background(), connMatch, q); err != nil {
		t.Fatalf("matched-role Query: unexpected error: %v", err)
	}
	if got := len(recMatch.submits()); got != 1 {
		t.Errorf("matched-role SubmitJob calls = %d, want 1", got)
	}

	svcMiss := bqBuildService(t, bqPolicyCallerRoleConstraintYAML)
	mismatched := policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
	mismatched.Role = "finance_agent"
	mismatched.Role = "other_agent"
	recMiss := newPolicyGateRecordingDriver(readyDriver())
	aMiss := bqMakeAdapterWithGate(t, svcMiss, mismatched, recMiss)
	connMiss := bqConnectAndGet(t, aMiss)

	_, err := aMiss.Query(context.Background(), connMiss, q)
	if err == nil {
		t.Fatal("mismatched-role Query: expected denial, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("mismatched-role Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("mismatched-role Query: code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if got := len(recMiss.submits()); got != 0 {
		t.Errorf("mismatched-role SubmitJob calls = %d, want 0", got)
	}
}
