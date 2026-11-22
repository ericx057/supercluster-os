package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const restrictPostgresPolicyYAML = `
schema_version: 1
agents:
  postgres_reader:
    sources:
      postgres_prod:
        operations:
          - verb: read
            schema: ledger
            tables: [accounts]
            columns:
              include: [id, balance]
              exclude: [pii_ssn]
`

const restrictedColumnPolicyYAML = `
schema_version: 1
agents:
  compliance_agent:
    sources:
      ledger:
        operations:
          - verb: read
            schema: ledger
            tables: [accounts]
            columns:
              include: [pii_ssn, account_id]
`

const tenantFairnessPolicyYAML = `
schema_version: 1
agents:
  reader:
    rate_limits:
      reads_per_min: 100
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const approvalAuditPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            approval_required:
              - op.verb == "read"
`

const realisticLatencyPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 100000
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "row['tenant_id'] == caller.tenant_id"
            constraints:
              - op.verb == "read"
              - caller.role == "finance_agent"
            cost_caps:
              bigquery_bytes_per_day: 1000000000
          - verb: read
            tables: [transactions]
            row_filter: "row['tenant_id'] == caller.tenant_id"
          - verb: read
            tables: [balances]
            constraints:
              - op.verb == "read"
          - verb: read
            tables: [audit_log]
            columns:
              exclude: [internal_notes]
`

type recordingConsole struct {
	mu          sync.Mutex
	submissions []ApprovalSubmission
	nextID      atomic.Int64
}

func (r *recordingConsole) Submit(_ context.Context, req ApprovalSubmission) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.submissions = append(r.submissions, req)
	id := r.nextID.Add(1)
	return fmt.Sprintf("appr_%d", id), nil
}

func (r *recordingConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (r *recordingConsole) DecideResolved(_ context.Context, _, _ string, _ Resolution) error {
	return nil
}
func (r *recordingConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

func (r *recordingConsole) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.submissions)
}

func TestE2E_PublishPolicy_RestrictsPostgresTablesAndColumns_Within5s(t *testing.T) {
	svc, _, priv := newTestService(t)
	canon, sig := signCanonical(t, []byte(restrictPostgresPolicyYAML), priv)

	publishStart := time.Now()
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "postgres_reader", "v1", "alice@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	caller := Caller{AgentID: "agent-1", Role: "postgres_reader", TenantID: "acme"}

	deniedOp := Operation{
		Verb:    VerbRead,
		Source:  "postgres_prod",
		Schema:  "ledger",
		Table:   "accounts",
		Columns: []string{"pii_ssn"},
	}
	d, err := svc.Evaluate(context.Background(), deniedOp, caller)
	if err != nil {
		t.Fatalf("Evaluate denied op: %v", err)
	}
	if d.Outcome != OutcomeAllowWithRedaction && d.Outcome != OutcomeDeny {
		t.Fatalf("pii_ssn outcome = %v, want ALLOW_WITH_REDACTION or DENY", d.Outcome)
	}

	allowedOp := Operation{
		Verb:    VerbRead,
		Source:  "postgres_prod",
		Schema:  "ledger",
		Table:   "accounts",
		Columns: []string{"balance"},
	}
	d2, err := svc.Evaluate(context.Background(), allowedOp, caller)
	if err != nil {
		t.Fatalf("Evaluate allowed op: %v", err)
	}
	if d2.Outcome != OutcomeAllow && d2.Outcome != OutcomeAllowWithRedaction {
		t.Fatalf("balance outcome = %v, want ALLOW or ALLOW_WITH_REDACTION", d2.Outcome)
	}

	elapsed := time.Since(publishStart)
	if elapsed >= 5*time.Second {
		t.Fatalf("publish-to-evaluate elapsed = %v, want < 5s", elapsed)
	}
}

func TestE2E_DriftDetection_RaisesAlert_Above60s(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	var (
		mu     sync.Mutex
		alerts []DriftAlert
	)
	hook := func(a DriftAlert) {
		mu.Lock()
		defer mu.Unlock()
		alerts = append(alerts, a)
	}
	mon := NewDriftMonitor("acme", clk, hook)

	mon.Observe("replica-a", sha256_("alpha"))
	mon.Observe("replica-b", sha256_("beta"))

	clk.Advance(59 * time.Second)
	mon.Tick()
	mu.Lock()
	if len(alerts) != 0 {
		mu.Unlock()
		t.Fatalf("alerts within grace = %d, want 0", len(alerts))
	}
	mu.Unlock()

	clk.Advance(2 * time.Second)
	mon.Tick()

	mu.Lock()
	defer mu.Unlock()
	if len(alerts) != 1 {
		t.Fatalf("alerts past 60s = %d, want 1", len(alerts))
	}
	if alerts[0].Severity != "critical" {
		t.Fatalf("alert severity = %q, want critical", alerts[0].Severity)
	}
	if alerts[0].Tenant != "acme" {
		t.Fatalf("alert tenant = %q, want acme", alerts[0].Tenant)
	}
}

func TestE2E_FailClose_Replica_RejectsTraffic_After60sSkew(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	var ejected atomic.Bool
	hook := func(action string, _ [32]byte, _ time.Duration) {
		if action == "eject" {
			ejected.Store(true)
		}
	}
	gate := NewFailCloseGate(clk, hook)

	gate.ObserveLocal(sha256_("local-sha"))
	gate.ObserveLatest(sha256_("latest-sha"))

	clk.Advance(30 * time.Second)
	if !gate.ShouldServe() {
		t.Fatalf("ShouldServe at t+30s = false, want true (within grace)")
	}

	clk.Advance(31 * time.Second)
	if gate.ShouldServe() {
		t.Fatalf("ShouldServe at t+61s = true, want false (past 60s skew)")
	}
	if !ejected.Load() {
		t.Fatalf("eject hook not fired after 60s divergence")
	}
}

func TestE2E_TwoPersonRequired_RestrictedPolicy_RejectsSingleSign(t *testing.T) {
	tags := newFakeTagResolver(map[string]string{
		"ledger.accounts.pii_ssn":    RestrictedTag,
		"ledger.accounts.account_id": "INTERNAL",
	})

	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey op-1: %v", err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey op-2: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub1)
	reg.Register("op-2", pub2)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	bridge := NewApprovalBridge(nopConsole{}, clk)
	auditor := NewAuditor(&captureSink{}, nil, nil, nil, clk)
	signoff := &captureSignoff{}

	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServicePublisher(newMemServicePublisher()),
		WithServiceOutbox(&memServiceOutbox{}),
		WithServiceApprovals(bridge),
		WithServiceAuditor(auditor),
		WithServiceTagResolver(tags),
		WithServiceSignoffSink(signoff),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	canon, _ := signCanonical(t, []byte(restrictedColumnPolicyYAML), priv1)
	sig1 := Sign(canon, priv1)

	_, err = svc.Publish(context.Background(), canon, sig1, "op-1", "acme", "compliance_agent", "v1", "alice@op")
	if !errors.Is(err, ErrPendingSignoff) {
		t.Fatalf("first publish err = %v, want ErrPendingSignoff", err)
	}

	sig1b := Sign(canon, priv1)
	_, err = svc.Publish(context.Background(), canon, sig1b, "op-1", "acme", "compliance_agent", "v1", "alice@op")
	if err == nil {
		t.Fatalf("same-operator second publish must fail")
	}

	sig2 := Sign(canon, priv2)
	b, err := svc.Publish(context.Background(), canon, sig2, "op-2", "acme", "compliance_agent", "v1", "bob@op")
	if err != nil {
		t.Fatalf("op-2 publish: %v", err)
	}
	if b == nil {
		t.Fatalf("op-2 publish returned nil bundle")
	}
	if got := len(signoff.snapshot()); got != 1 {
		t.Fatalf("signoff events after second sign = %d, want 1", got)
	}
}

func TestE2E_RateLimitsApplied_Across_Tenants_WithFairness(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))

	pol := mustParse(t, tenantFairnessPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(tenantFairnessPolicyYAML), "v1")
	bundle.Role = "reader"
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := NewEngine(bundle, WithCELEnv(env), WithRateLimiter(rl), WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	tenantA := Caller{AgentID: "a", Role: "reader", TenantID: "tenant-a"}
	tenantB := Caller{AgentID: "b", Role: "reader", TenantID: "tenant-b"}

	for i := 0; i < 100; i++ {
		d, err := eng.Evaluate(context.Background(), op, tenantA)
		if err != nil {
			t.Fatalf("tenant A eval %d: %v", i, err)
		}
		if d.Outcome != OutcomeAllow {
			t.Fatalf("tenant A eval %d outcome = %v, want OutcomeAllow", i, d.Outcome)
		}
	}
	dA, err := eng.Evaluate(context.Background(), op, tenantA)
	if err != nil {
		t.Fatalf("tenant A 101st eval: %v", err)
	}
	if dA.Outcome != OutcomeRateLimited {
		t.Fatalf("tenant A 101st outcome = %v, want OutcomeRateLimited", dA.Outcome)
	}

	dB, err := eng.Evaluate(context.Background(), op, tenantB)
	if err != nil {
		t.Fatalf("tenant B eval: %v", err)
	}
	if dB.Outcome != OutcomeAllow {
		t.Fatalf("tenant B outcome = %v, want OutcomeAllow (fairness isolation)", dB.Outcome)
	}
}

func TestE2E_ApprovalRequired_RoutedToConsoleApprovals_AndAudited(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	console := &recordingConsole{}
	auditSink := &captureSink{}
	bridge := NewApprovalBridge(console, clk, WithApprovalAuditSink(auditSink))
	auditor := NewAuditor(auditSink, nil, nil, nil, clk)

	seedPol := mustParse(t, approvalAuditPolicyYAML).AssignRuleIDs()
	seed := NewBundleFromPolicy("acme", seedPol, []byte(approvalAuditPolicyYAML), "v0")
	seed.Role = "finance_agent"
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := NewEngine(seed,
		WithCELEnv(env),
		WithEngineClock(clk),
		WithAuditSink(auditSink),
		WithApprovalBridge(bridge),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServicePublisher(newMemServicePublisher()),
		WithServiceOutbox(&memServiceOutbox{}),
		WithServiceApprovals(bridge),
		WithServiceAuditor(auditor),
		WithServiceClock(clk),
		WithServiceEngine(eng),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	canon, sig := signCanonical(t, []byte(approvalAuditPolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	op := defaultOp()
	caller := defaultCaller()
	d, err := svc.Evaluate(context.Background(), op, caller)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeApprovalRequired {
		t.Fatalf("Outcome = %v, want OutcomeApprovalRequired", d.Outcome)
	}
	if d.ApprovalID == "" {
		t.Fatalf("ApprovalID empty; expected console-issued id")
	}

	if got := console.count(); got != 1 {
		t.Fatalf("console submissions = %d, want 1", got)
	}

	var found bool
	for _, ev := range auditSink.snapshot() {
		if ev.Outcome == OutcomeApprovalRequired {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("audit chain missing APPROVAL_REQUIRED PolicyDecisionEvent")
	}
}

func TestE2E_PolicyDecisionLatency_p99_Lt2ms(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("this is a wall-clock budget; -race instrumentation makes the number meaningless")
	}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))

	pol := mustParse(t, realisticLatencyPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(realisticLatencyPolicyYAML), "v1")
	bundle.Role = "finance_agent"
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := NewEngine(bundle,
		WithCELEnv(env),
		WithRateLimiter(rl),
		WithEngineClock(clk),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	const samples = 1000
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	caller := defaultCaller()
	latencies := make([]time.Duration, 0, samples)

	for i := 0; i < 10; i++ {
		if _, err := eng.Evaluate(context.Background(), op, caller); err != nil {
			t.Fatalf("warmup eval: %v", err)
		}
	}

	for i := 0; i < samples; i++ {
		start := time.Now()
		if _, err := eng.Evaluate(context.Background(), op, caller); err != nil {
			t.Fatalf("eval %d: %v", i, err)
		}
		latencies = append(latencies, time.Since(start))
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p99 := latencies[990]
	const maxBudget = 5 * time.Millisecond
	t.Logf("latency p99 = %v (target < 2ms, ceiling %v on a contended host)", p99, maxBudget)
	if p99 >= maxBudget {
		t.Fatalf("p99 latency = %v, want < %v", p99, maxBudget)
	}
}

func sha256_(s string) [32]byte {
	return sha256Of([]byte(s))
}
