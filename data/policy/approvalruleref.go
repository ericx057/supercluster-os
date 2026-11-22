package policy

import "context"

type ApprovalRuleRef struct {
	Role    string
	Version string
	RuleIDs []RuleID
}

type approvalRuleKey struct{}

// WithApprovalRuleRef carries the ref to the bridge without widening
// the ApprovalBridge interface.
func WithApprovalRuleRef(ctx context.Context, r ApprovalRuleRef) context.Context {
	return context.WithValue(ctx, approvalRuleKey{}, r)
}

func ApprovalRuleRefFrom(ctx context.Context) (ApprovalRuleRef, bool) {
	r, ok := ctx.Value(approvalRuleKey{}).(ApprovalRuleRef)
	return r, ok
}
