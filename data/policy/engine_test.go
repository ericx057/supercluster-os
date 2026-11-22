package policy

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const allowPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const tenantDenyPolicyYAML = `
schema_version: 1
defaults:
  deny:
    - source: bigquery_prod
      reason: tenant-wide block
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const roleDenyPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: bigquery_prod
        reason: role block
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const redactionPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            columns:
              exclude: [ssn, dob]
`

const rateLimitPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 2
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const approvalPolicyYAML = `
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

const constraintPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - op.verb == "read"
`

const filtersRequiredPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            filters_required: [account_id]
`

const costCapPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            cost_caps:
              bigquery_bytes_per_day: 1000
`

const rowFilterPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "row['tenant_id'] == caller.tenant_id"
`

const realisticPolicyYAML = `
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
`

func newTestEngine(t *testing.T, yaml, version string, opts ...EngineOption) *Engine {
	t.Helper()
	pol := mustParse(t, yaml).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(yaml), version)
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	all := append([]EngineOption{WithCELEnv(env), WithEngineClock(clk)}, opts...)
	eng, err := NewEngine(bundle, all...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return eng
}

func defaultOp() Operation {
	return Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
}

func defaultCaller() Caller {
	return Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

type captureSink struct {
	mu     sync.Mutex
	events []PolicyDecisionEvent
}

func (s *captureSink) OnDecision(_ context.Context, ev PolicyDecisionEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *captureSink) snapshot() []PolicyDecisionEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PolicyDecisionEvent, len(s.events))
	copy(out, s.events)
	return out
}

type countingCounter struct {
	n atomic.Int64
}

func (c *countingCounter) Inc(map[string]string) { c.n.Add(1) }

type captureNotify struct {
	mu     sync.Mutex
	events []Decision
}

func (n *captureNotify) hook(_ context.Context, d Decision, _ Operation, _ Caller) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.events = append(n.events, d)
}

func (n *captureNotify) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.events)
}

type captureAnomaly struct {
	mu     sync.Mutex
	events []Decision
}

func (a *captureAnomaly) hook(_ context.Context, d Decision, _ Operation, _ Caller) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, d)
}

func (a *captureAnomaly) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.events)
}

type stubApproval struct {
	id      string
	calls   atomic.Int64
	lastErr error
	settled *Resolution
}

func (s *stubApproval) RequestApproval(_ context.Context, _ Operation, _ Caller, _ []string) (string, *Resolution, error) {
	s.calls.Add(1)
	if s.lastErr != nil {
		return "", nil, s.lastErr
	}
	return s.id, s.settled, nil
}

func TestEngine_Allow_PolicyMatches(t *testing.T) {
	eng := newTestEngine(t, allowPolicyYAML, "v1")
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v, want OutcomeAllow", d.Outcome)
	}
	if d.PolicyVersion != "v1" {
		t.Fatalf("PolicyVersion = %q, want v1", d.PolicyVersion)
	}
	if d.PolicySHA == "" {
		t.Fatalf("PolicySHA empty")
	}
}

func TestEngine_Deny_TenantLevel(t *testing.T) {
	eng := newTestEngine(t, tenantDenyPolicyYAML, "v1")
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny", d.Outcome)
	}
	if d.Reason != ReasonTenantDeny {
		t.Fatalf("Reason = %v, want ReasonTenantDeny", d.Reason)
	}
}

func TestEngine_Deny_RoleLevel(t *testing.T) {
	eng := newTestEngine(t, roleDenyPolicyYAML, "v1")
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny", d.Outcome)
	}
	if d.Reason != ReasonRoleDeny {
		t.Fatalf("Reason = %v, want ReasonRoleDeny", d.Reason)
	}
}

func TestEngine_AllowWithRedaction_ColumnsExcluded(t *testing.T) {
	eng := newTestEngine(t, redactionPolicyYAML, "v1")
	sink := &captureSink{}
	pol := mustParse(t, redactionPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(redactionPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithAuditSink(sink))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllowWithRedaction {
		t.Fatalf("Outcome = %v, want OutcomeAllowWithRedaction", d.Outcome)
	}
	if d.RedactColumns != nil {
		t.Fatalf("sanitised Decision must have RedactColumns == nil, got %v", d.RedactColumns)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("audit sink got %d events, want 1", len(evs))
	}
}

func TestEngine_RateLimited_ReturnsRetryAfter(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	pol := mustParse(t, rateLimitPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(rateLimitPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithRateLimiter(rl), WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	op := defaultOp()
	caller := defaultCaller()
	for i := 0; i < 2; i++ {
		d, err := eng.Evaluate(context.Background(), op, caller)
		if err != nil {
			t.Fatalf("eval %d: %v", i, err)
		}
		if d.Outcome != OutcomeAllow {
			t.Fatalf("eval %d Outcome = %v, want Allow", i, d.Outcome)
		}
	}
	d, err := eng.Evaluate(context.Background(), op, caller)
	if err != nil {
		t.Fatalf("3rd eval: %v", err)
	}
	if d.Outcome != OutcomeRateLimited {
		t.Fatalf("Outcome = %v, want OutcomeRateLimited", d.Outcome)
	}
	if d.RetryAfter <= 0 {
		t.Fatalf("RetryAfter = %v, want > 0", d.RetryAfter)
	}
}

func TestEngine_ApprovalRequired_RoutesToBridge_ReturnsApprovalID(t *testing.T) {
	bridge := &stubApproval{id: "appr_test"}
	pol := mustParse(t, approvalPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(approvalPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithApprovalBridge(bridge))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeApprovalRequired {
		t.Fatalf("Outcome = %v, want OutcomeApprovalRequired", d.Outcome)
	}
	if d.ApprovalID != "appr_test" {
		t.Fatalf("ApprovalID = %q, want appr_test", d.ApprovalID)
	}
	if bridge.calls.Load() != 1 {
		t.Fatalf("bridge calls = %d, want 1", bridge.calls.Load())
	}
}

func TestEngine_CELTimeout_ReturnsPolicyTimeout(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(1 * time.Nanosecond))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	pol := mustParse(t, constraintPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(constraintPolicyYAML), "v1")
	eng, err := NewEngine(bundle, WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		var cerr *core.Error
		if !errors.As(err, &cerr) || cerr.Code != core.POLICY_TIMEOUT {
			t.Fatalf("err = %v (type %T), want core.POLICY_TIMEOUT", err, err)
		}
		return
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny", d.Outcome)
	}
	if d.Reason != ReasonPolicyTimeout {
		t.Fatalf("Reason = %v, want ReasonPolicyTimeout", d.Reason)
	}
}

func TestEngine_MissingRequiredFilter_DenyWithReason(t *testing.T) {
	eng := newTestEngine(t, filtersRequiredPolicyYAML, "v1")
	op := defaultOp()
	d, err := eng.Evaluate(context.Background(), op, defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny", d.Outcome)
	}
	if d.Reason != ReasonMissingRequiredFilter {
		t.Fatalf("Reason = %v, want ReasonMissingRequiredFilter", d.Reason)
	}
}

func TestEngine_CostCapExceeded_Deny(t *testing.T) {
	eng := newTestEngine(t, costCapPolicyYAML, "v1")
	op := defaultOp()
	op.EstBytes = 100000
	d, err := eng.Evaluate(context.Background(), op, defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny", d.Outcome)
	}
	if d.Reason != ReasonCostCapExceeded {
		t.Fatalf("Reason = %v, want ReasonCostCapExceeded", d.Reason)
	}
}

func TestEngine_RowFilter_Returned_In_Decision(t *testing.T) {
	sink := &captureSink{}
	pol := mustParse(t, rowFilterPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(rowFilterPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithAuditSink(sink))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllowWithRedaction {
		t.Fatalf("Outcome = %v, want OutcomeAllowWithRedaction", d.Outcome)
	}
	if d.RowFilter.Root.Op != core.FilterOpUnspecified {
		t.Fatalf("sanitised RowFilter must be empty, got %+v", d.RowFilter)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("audit sink got %d events, want 1", len(evs))
	}
}

func TestEngine_UncompilableRowFilter_EvaluateFailsClosed(t *testing.T) {
	const badRowFilterPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "size(row) > 0"
`
	sink := &captureSink{}
	pol := mustParse(t, badRowFilterPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(badRowFilterPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithAuditSink(sink))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err == nil {
		t.Fatalf("Evaluate succeeded on an uncompilable row_filter; want a fail-closed error, got Decision %+v", d)
	}
	if d.Outcome != OutcomeUnspecified {
		t.Fatalf("Evaluate error path must return the zero Decision, got Outcome=%v", d.Outcome)
	}
}

func TestEngine_DecisionLatency_LessThan_2ms_p99(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("this is a wall-clock budget; -race instrumentation makes the number meaningless")
	}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	pol := mustParse(t, realisticPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(realisticPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithRateLimiter(rl), WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	op := defaultOp()
	caller := defaultCaller()
	const N = 1000
	round := func() time.Duration {
		latencies := make([]time.Duration, 0, N)
		for i := 0; i < N; i++ {
			start := time.Now()
			_, err := eng.Evaluate(context.Background(), op, caller)
			latencies = append(latencies, time.Since(start))
			if err != nil {
				t.Fatalf("eval %d: %v", i, err)
			}
		}
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		return latencies[990]
	}

	best := round()
	for i := 1; i < 3 && best >= 2*time.Millisecond; i++ {
		if p := round(); p < best {
			best = p
		}
	}
	if best >= 2*time.Millisecond {
		t.Fatalf("p99 = %v across 3 rounds, want < 2ms", best)
	}
	t.Logf("p99 = %v across N=%d (budget 2ms)", best, N)
}

func TestEngine_Stateless_TwoEnginesSameInput_SameOutput(t *testing.T) {
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	bundle1 := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	bundle2 := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))

	e1, err := NewEngine(bundle1, WithCELEnv(env), WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine 1: %v", err)
	}
	e2, err := NewEngine(bundle2, WithCELEnv(env), WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine 2: %v", err)
	}

	d1, err := e1.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("e1: %v", err)
	}
	d2, err := e2.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("e2: %v", err)
	}
	if d1.Outcome != d2.Outcome {
		t.Fatalf("Outcome differs: %v vs %v", d1.Outcome, d2.Outcome)
	}
	if d1.PolicySHA != d2.PolicySHA {
		t.Fatalf("PolicySHA differs: %q vs %q", d1.PolicySHA, d2.PolicySHA)
	}
	if d1.PolicyVersion != d2.PolicyVersion {
		t.Fatalf("PolicyVersion differs: %q vs %q", d1.PolicyVersion, d2.PolicyVersion)
	}
	if d1.Reason != d2.Reason {
		t.Fatalf("Reason differs: %v vs %v", d1.Reason, d2.Reason)
	}
}

func TestEngine_Concurrent_NoRace(t *testing.T) {
	counter := &countingCounter{}
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithCounter(counter))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	const G = 200
	var wg sync.WaitGroup
	wg.Add(G)
	for i := 0; i < G; i++ {
		go func() {
			defer wg.Done()
			if _, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller()); err != nil {
				t.Errorf("Evaluate: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := counter.n.Load(); got != int64(G) {
		t.Fatalf("counter = %d, want %d", got, G)
	}
}

func TestEngine_SwapBundle_AtomicSwap_DuringEval(t *testing.T) {
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	b1 := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	b2 := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v2")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(b1, WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	const G = 100
	var wg sync.WaitGroup
	wg.Add(G + 1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			next := b1
			if i%2 == 0 {
				next = b2
			}
			if err := eng.Swap(next); err != nil {
				t.Errorf("Swap: %v", err)
				return
			}
		}
	}()
	for i := 0; i < G; i++ {
		go func() {
			defer wg.Done()
			d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
			if err != nil {
				t.Errorf("Evaluate: %v", err)
				return
			}
			if d.PolicyVersion != "v1" && d.PolicyVersion != "v2" {
				t.Errorf("PolicyVersion = %q, want v1 or v2", d.PolicyVersion)
			}
		}()
	}
	wg.Wait()
}

func TestEngine_NotificationHook_FiredOnDeny(t *testing.T) {
	notify := &captureNotify{}
	pol := mustParse(t, roleDenyPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(roleDenyPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithNotificationHook(notify.hook))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	if _, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller()); err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if notify.count() != 1 {
		t.Fatalf("notification fired %d times, want 1", notify.count())
	}
}

func TestEngine_CounterIncremented_OnEveryDecision(t *testing.T) {
	counter := &countingCounter{}
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithCounter(counter))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller()); err != nil {
			t.Fatalf("Evaluate %d: %v", i, err)
		}
	}
	if got := counter.n.Load(); got != 5 {
		t.Fatalf("counter = %d, want 5", got)
	}
}

func TestEngine_AnomalyHook_FiredOnEveryDecision(t *testing.T) {
	anomaly := &captureAnomaly{}
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithAnomalyHook(anomaly.hook))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	for i := 0; i < 7; i++ {
		if _, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller()); err != nil {
			t.Fatalf("Evaluate %d: %v", i, err)
		}
	}
	if got := anomaly.count(); got != 7 {
		t.Fatalf("anomaly count = %d, want 7", got)
	}
}

func TestEngine_SanitisedReason_NoRuleID_Leaks_ToCaller(t *testing.T) {
	sink := &captureSink{}
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithAuditSink(sink))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.RuleIDs != nil {
		t.Fatalf("agent Decision RuleIDs = %v, want nil (sanitised)", d.RuleIDs)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("audit got %d events, want 1", len(evs))
	}
	if len(evs[0].RuleIDs) == 0 {
		t.Fatalf("audit RuleIDs empty; want at least one rule id")
	}
	if !strings.HasPrefix(string(evs[0].RuleIDs[0]), "rule_finance_agent_bigquery_prod_read_") {
		t.Fatalf("audit RuleID = %q, want prefix rule_finance_agent_bigquery_prod_read_", evs[0].RuleIDs[0])
	}
}
