package policy

import (
	"context"
	"errors"
	"testing"
)

const snowflakeCostCapPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            cost_caps:
              snowflake_credits_per_day: 1.0
`

const constraintFailPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - "1 == 2"
`

const constraintErrPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - "tenant.region(caller.tenant_id) == \"us-east\""
`

func TestEngine_NewEngine_NilBundle_Errors(t *testing.T) {
	if _, err := NewEngine(nil); err == nil {
		t.Fatalf("expected error for nil bundle, got nil")
	}
}

func TestEngine_Swap_NilBundle_Errors(t *testing.T) {
	eng := newTestEngine(t, allowPolicyYAML, "v1")
	if err := eng.Swap(nil); err == nil {
		t.Fatalf("expected error for nil bundle in Swap, got nil")
	}
}

func TestEngine_OutOfScope_Deny(t *testing.T) {
	eng := newTestEngine(t, allowPolicyYAML, "v1")
	op := defaultOp()
	op.Table = "unknown_table"
	d, err := eng.Evaluate(context.Background(), op, defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonOutOfScope {
		t.Fatalf("(%v, %v), want (Deny, OutOfScope)", d.Outcome, d.Reason)
	}
}

func TestEngine_CostCap_SnowflakeCredits_Deny(t *testing.T) {
	eng := newTestEngine(t, snowflakeCostCapPolicyYAML, "v1")
	op := defaultOp()
	op.EstCredits = 5.0
	d, err := eng.Evaluate(context.Background(), op, defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonCostCapExceeded {
		t.Fatalf("(%v, %v), want (Deny, CostCapExceeded)", d.Outcome, d.Reason)
	}
}

func TestEngine_CELNotConfigured_FailsClosed(t *testing.T) {
	pol := mustParse(t, constraintPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(constraintPolicyYAML), "v1")
	eng, err := NewEngine(bundle)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonConstraintViolation {
		t.Fatalf("(%v, %v), want (Deny, ConstraintViolation)", d.Outcome, d.Reason)
	}
}

func TestEngine_ConstraintFalse_Deny(t *testing.T) {
	eng := newTestEngine(t, constraintFailPolicyYAML, "v1")
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonConstraintViolation {
		t.Fatalf("(%v, %v), want (Deny, ConstraintViolation)", d.Outcome, d.Reason)
	}
}

func TestEngine_ConstraintError_NonTimeout_Deny(t *testing.T) {
	pol := mustParse(t, constraintErrPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(constraintErrPolicyYAML), "v1")
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := NewEngine(bundle, WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonPolicyEvalError {
		t.Fatalf("(%v, %v), want (Deny, PolicyEvalError)", d.Outcome, d.Reason)
	}
}

func TestEngine_Swap_ResetsRateLimiter(t *testing.T) {
	rl := NewRateLimiter()
	pol := mustParse(t, allowPolicyYAML).AssignRuleIDs()
	b1 := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v1")
	b2 := NewBundleFromPolicy("acme", pol, []byte(allowPolicyYAML), "v2")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(b1, WithCELEnv(env), WithRateLimiter(rl))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	if err := eng.Swap(b2); err != nil {
		t.Fatalf("Swap: %v", err)
	}
}

func TestEngine_ApprovalBridge_Error(t *testing.T) {
	bridge := &stubApproval{lastErr: errors.New("queue unavailable")}
	pol := mustParse(t, approvalPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(approvalPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithApprovalBridge(bridge))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	_, err = eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err == nil {
		t.Fatalf("expected error from Evaluate when bridge fails, got nil")
	}
}

func TestEngine_ApprovalBridge_Error_StillAudits(t *testing.T) {
	bridge := &stubApproval{lastErr: errors.New("queue unavailable")}
	sink := &captureSink{}
	counter := &countingCounter{}
	pol := mustParse(t, approvalPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(approvalPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle,
		WithCELEnv(env),
		WithApprovalBridge(bridge),
		WithAuditSink(sink),
		WithCounter(counter),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	_, err = eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("AuditSink saw %d events; want exactly 1 on every Evaluate", len(evs))
	}
	if evs[0].Outcome != OutcomeDeny {
		t.Fatalf("event outcome = %v, want OutcomeDeny", evs[0].Outcome)
	}
	if evs[0].PolicySHA == "" || evs[0].PolicyVersion == "" {
		t.Fatalf("event missing PolicySHA/PolicyVersion: %+v", evs[0])
	}
	if got := counter.n.Load(); got != 1 {
		t.Fatalf("Counter.Inc called %d times; want 1", got)
	}
}
