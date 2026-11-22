package policy

import (
	"context"
	"testing"
	"time"
)

func TestEngine_ApprovalRuleRefReachesBridge(t *testing.T) {
	var got ApprovalRuleRef
	bridge := &ctxBridge{fn: func(ctx context.Context) { got, _ = ApprovalRuleRefFrom(ctx) }}
	eng := approvalGateEngine(t, approvalPolicyYAML, true, bridge)
	if _, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller()); err != nil {
		t.Fatal(err)
	}
	if got.Role != "finance_agent" || got.Version != "approvalgate-v1" || len(got.RuleIDs) == 0 {
		t.Fatalf("rule ref = %+v", got)
	}
}

func TestEngine_ApprovalRuleRefKeepsEvaluatedBundleVersion(t *testing.T) {
	var got ApprovalRuleRef
	bridge := &ctxBridge{fn: func(ctx context.Context) { got, _ = ApprovalRuleRefFrom(ctx) }}
	eng := approvalGateEngine(t, approvalPolicyYAML, true, bridge)
	pol := mustParse(t, approvalPolicyYAML).AssignRuleIDs()
	next := NewBundleFromPolicy("acme", pol, []byte(approvalPolicyYAML), "approvalgate-v2")
	clk := &swapClock{}
	eng.clock = clk
	clk.fn = func() { _ = eng.Swap(next) }
	d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatal(err)
	}
	if eng.ActiveBundle().Version != "approvalgate-v2" {
		t.Fatal("bundle was not swapped during evaluation")
	}
	if got.Version != d.PolicyVersion || got.Version != "approvalgate-v1" {
		t.Fatalf("rule ref version = %q, decision version = %q", got.Version, d.PolicyVersion)
	}
}

type swapClock struct {
	calls int
	fn    func()
}

func (c *swapClock) Now() time.Time {
	if c.calls++; c.calls > 1 {
		c.fn()
	}
	return time.Unix(0, 0)
}

type ctxBridge struct{ fn func(context.Context) }

func (b *ctxBridge) RequestApproval(ctx context.Context, _ Operation, _ Caller, _ []string) (string, *Resolution, error) {
	b.fn(ctx)
	return "appr", nil, nil
}
