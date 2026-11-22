package policy

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const approvalNoMatchPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            approval_required:
              - op.verb == "write"
`

func approvalGateEngine(t *testing.T, yaml string, withCEL bool, bridge ApprovalBridge) *Engine {
	t.Helper()
	pol := mustParse(t, yaml).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(yaml), "approvalgate-v1")
	var opts []EngineOption
	if withCEL {
		env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
		if err != nil {
			t.Fatalf("NewCELEnvironment: %v", err)
		}
		opts = append(opts, WithCELEnv(env))
	}
	if bridge != nil {
		opts = append(opts, WithApprovalBridge(bridge))
	}
	eng, err := NewEngine(bundle, opts...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return eng
}

func TestEngine_ApprovalGate_FailsClosed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name            string
		yaml            string
		withCEL         bool
		withBridge      bool
		wantOutcome     Outcome
		wantReason      DenyReason
		wantApprovalID  string
		wantBridgeCalls int64
	}{
		{
			name:        "matching expression, no bridge installed, denies",
			yaml:        approvalPolicyYAML,
			withCEL:     true,
			withBridge:  false,
			wantOutcome: OutcomeDeny,
			wantReason:  ReasonApprovalUnavailable,
		},
		{
			name:            "bridge installed but no CEL env, denies",
			yaml:            approvalPolicyYAML,
			withCEL:         false,
			withBridge:      true,
			wantOutcome:     OutcomeDeny,
			wantReason:      ReasonApprovalUnavailable,
			wantBridgeCalls: 0,
		},
		{
			name:        "neither bridge nor CEL env, denies",
			yaml:        approvalPolicyYAML,
			withCEL:     false,
			withBridge:  false,
			wantOutcome: OutcomeDeny,
			wantReason:  ReasonApprovalUnavailable,
		},
		{
			name:            "matching expression with bridge and CEL, routes to approval",
			yaml:            approvalPolicyYAML,
			withCEL:         true,
			withBridge:      true,
			wantOutcome:     OutcomeApprovalRequired,
			wantApprovalID:  "appr_gate",
			wantBridgeCalls: 1,
		},
		{
			name:            "non-matching expression with bridge and CEL, allows",
			yaml:            approvalNoMatchPolicyYAML,
			withCEL:         true,
			withBridge:      true,
			wantOutcome:     OutcomeAllow,
			wantBridgeCalls: 0,
		},
		{
			name:        "non-matching expression, no bridge installed, allows",
			yaml:        approvalNoMatchPolicyYAML,
			withCEL:     true,
			withBridge:  false,
			wantOutcome: OutcomeAllow,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var bridge *stubApproval
			var installed ApprovalBridge
			if tc.withBridge {
				bridge = &stubApproval{id: "appr_gate"}
				installed = bridge
			}
			eng := approvalGateEngine(t, tc.yaml, tc.withCEL, installed)

			d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if d.Outcome != tc.wantOutcome {
				t.Fatalf("Outcome = %v, want %v (reason %q)", d.Outcome, tc.wantOutcome, d.Reason)
			}
			if tc.wantOutcome == OutcomeDeny && d.Reason != tc.wantReason {
				t.Fatalf("Reason = %q, want %q — an unwired approval gate is an operator "+
					"configuration defect and must not be filed under a policy refusal",
					d.Reason, tc.wantReason)
			}
			if tc.wantApprovalID != "" && d.ApprovalID != tc.wantApprovalID {
				t.Fatalf("ApprovalID = %q, want %q", d.ApprovalID, tc.wantApprovalID)
			}
			if bridge != nil && bridge.calls.Load() != tc.wantBridgeCalls {
				t.Fatalf("bridge calls = %d, want %d", bridge.calls.Load(), tc.wantBridgeCalls)
			}
		})
	}
}

const approvalRegionPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            approval_required:
              - caller.region == "eu"
`

func TestEngine_ApprovalGate_LegitimateFallThroughIsNotCached(t *testing.T) {
	t.Parallel()
	bridge := &stubApproval{id: "appr_region"}
	pol := mustParse(t, approvalRegionPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(approvalRegionPolicyYAML), "region-v1")
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := NewEngine(bundle,
		WithCELEnv(env),
		WithApprovalBridge(bridge),
		WithDecisionCache(NewMemoryDecisionCache()))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	us := Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme", Region: "us"}
	eu := Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme", Region: "eu"}

	first, err := eng.Evaluate(context.Background(), defaultOp(), us)
	if err != nil {
		t.Fatalf("Evaluate(us): %v", err)
	}
	if first.Outcome != OutcomeAllow {
		t.Fatalf("us Outcome = %v, want OutcomeAllow (caller.region == \"eu\" is false)", first.Outcome)
	}

	second, err := eng.Evaluate(context.Background(), defaultOp(), eu)
	if err != nil {
		t.Fatalf("Evaluate(eu): %v", err)
	}
	if second.Outcome != OutcomeApprovalRequired {
		t.Fatalf("eu Outcome = %v, want OutcomeApprovalRequired — the eu caller was served "+
			"the us caller's cached ALLOW and never reached the approval gate", second.Outcome)
	}
	if bridge.calls.Load() != 1 {
		t.Fatalf("bridge calls = %d, want 1 — the approval gate was never reached", bridge.calls.Load())
	}
}

const constraintRegionPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - caller.region == "us"
`

func TestEngine_Constraints_PassingEvaluationIsNotCached(t *testing.T) {
	t.Parallel()
	pol := mustParse(t, constraintRegionPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(constraintRegionPolicyYAML), "constraint-v1")
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := NewEngine(bundle, WithCELEnv(env), WithDecisionCache(NewMemoryDecisionCache()))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	us := Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme", Region: "us"}
	eu := Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme", Region: "eu"}

	first, err := eng.Evaluate(context.Background(), defaultOp(), us)
	if err != nil {
		t.Fatalf("Evaluate(us): %v", err)
	}
	if first.Outcome != OutcomeAllow {
		t.Fatalf("us Outcome = %v, want OutcomeAllow (the constraint passes)", first.Outcome)
	}

	second, err := eng.Evaluate(context.Background(), defaultOp(), eu)
	if err != nil {
		t.Fatalf("Evaluate(eu): %v", err)
	}
	if second.Outcome != OutcomeDeny {
		t.Fatalf("eu Outcome = %v, want OutcomeDeny — the eu caller was served the us "+
			"caller's cached ALLOW and never had the constraint evaluated", second.Outcome)
	}
	if second.Reason != ReasonConstraintViolation {
		t.Fatalf("eu Reason = %q, want %q", second.Reason, ReasonConstraintViolation)
	}
}

func TestApprovalUnavailableIsAValidDenyReason(t *testing.T) {
	t.Parallel()
	if !ReasonApprovalUnavailable.Valid() {
		t.Fatal("ReasonApprovalUnavailable must be in the DenyReason allowlist")
	}
	if ReasonApprovalUnavailable == ReasonConstraintViolation {
		t.Fatal("ReasonApprovalUnavailable must be distinct from ReasonConstraintViolation")
	}
}

func TestGate_ApprovalUnavailable_SurfacesToAdapter(t *testing.T) {
	t.Parallel()
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	svc := gateServiceWithEngine(t, gateApprovalPolicyYAML, WithCELEnv(env))
	g := NewGate(svc)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Decision.Reason != ReasonApprovalUnavailable {
		t.Fatalf("Decision.Reason = %q, want %q", res.Decision.Reason, ReasonApprovalUnavailable)
	}
	if res.Err == nil || res.Err.Code != core.PERMISSION_DENIED {
		t.Fatalf("Err = %v, want PERMISSION_DENIED", res.Err)
	}
	if res.Allow {
		t.Fatal("Allow = true, want false for an unwired approval gate")
	}
	if !strings.Contains(res.Err.Error(), string(ReasonApprovalUnavailable)) {
		t.Fatalf("Err.Error() = %q, want it to carry %q", res.Err.Error(), ReasonApprovalUnavailable)
	}
}

const testCELTimeout = 5 * time.Second

func settledEngine(t *testing.T, res *Resolution) (*Engine, *stubApproval) {
	t.Helper()
	bridge := &stubApproval{id: "appr_settled", settled: res}
	return approvalGateEngine(t, approvalPolicyYAML, true, bridge), bridge
}

func TestEngine_SettledGrantAnswersTheRequest(t *testing.T) {
	eng, bridge := settledEngine(t, &Resolution{Kind: ResolutionGrant})

	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v (reason %q), want Allow: a precedent grant must answer the request, not hand back an id for a case that is already closed",
			d.Outcome, d.Reason)
	}
	if d.ApprovalID != "" {
		t.Fatalf("ApprovalID = %q on an answered request", d.ApprovalID)
	}
	if bridge.calls.Load() != 1 {
		t.Fatalf("bridge calls = %d, want 1", bridge.calls.Load())
	}
}

func TestEngine_SettledDenyRefusesNow(t *testing.T) {
	eng, _ := settledEngine(t, &Resolution{Kind: ResolutionDeny})

	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want Deny", d.Outcome)
	}
	if d.Reason != ReasonApprovalDenied {
		t.Fatalf("Reason = %q, want %q", d.Reason, ReasonApprovalDenied)
	}
}

func TestEngine_SettledResolutionsItCannotApplyStillWait(t *testing.T) {
	cases := []struct {
		name string
		res  Resolution
	}{
		{"scoped grant", Resolution{Kind: ResolutionGrantScoped, ScopedColumns: []string{"id"}}},
		{"monitored grant", Resolution{Kind: ResolutionGrantMonitored, MonitorTag: "watch"}},
		{"unspecified", Resolution{Kind: ResolutionUnspecified}},
		{"unknown kind", Resolution{Kind: ResolutionKind(99)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := tc.res
			eng, _ := settledEngine(t, &res)

			d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if d.Outcome != OutcomeApprovalRequired {
				t.Fatalf("Outcome = %v, want ApprovalRequired: a resolution this engine cannot apply must not become an allow", d.Outcome)
			}
			if d.ApprovalID != "appr_settled" {
				t.Fatalf("ApprovalID = %q, want the id to wait on", d.ApprovalID)
			}
		})
	}
}

func TestEngine_SettledGrantPastItsTimeBoxWaits(t *testing.T) {
	eng, _ := settledEngine(t, &Resolution{
		Kind:      ResolutionGrant,
		ExpiresAt: time.Now().Add(-time.Minute),
	})

	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeApprovalRequired {
		t.Fatalf("Outcome = %v, want ApprovalRequired: the time box had lapsed", d.Outcome)
	}
}

func TestEngine_SettledGrantInsideItsTimeBoxAnswers(t *testing.T) {
	eng, _ := settledEngine(t, &Resolution{
		Kind:      ResolutionGrant,
		ExpiresAt: time.Now().Add(time.Hour),
	})

	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v, want Allow", d.Outcome)
	}
}
