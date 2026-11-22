package policy

import (
	"context"
	"errors"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Operation must be built from the actual query; the gate does not synthesise one.
type AdapterRequest struct {
	Op     Operation
	Caller Caller
}

// AdapterResult.Decision carries the row_filter and redact_columns the adapter must
// honour even on ALLOW. Err is set on every non-allow path.
type AdapterResult struct {
	Allow    bool
	Decision Decision
	Err      *core.Error
}

type Gate struct {
	svc *Service
}

func NewGate(svc *Service) *Gate { return &Gate{svc: svc} }

func (g *Gate) Service() *Service { return g.svc }

func (g *Gate) Check(ctx context.Context, req AdapterRequest) AdapterResult {
	if g == nil || g.svc == nil {
		return AdapterResult{Err: core.New(core.INTERNAL_ERROR, "policy gate not configured")}
	}
	d, err := g.svc.Evaluate(ctx, req.Op, req.Caller)
	if err != nil {
		// Pass a *core.Error through; wrap anything else as INTERNAL_ERROR.
		var cerr *core.Error
		if errors.As(err, &cerr) {
			return AdapterResult{Decision: d, Err: cerr}
		}
		return AdapterResult{Decision: d, Err: core.New(core.INTERNAL_ERROR, err.Error())}
	}
	return translateDecision(d)
}

func translateDecision(d Decision) AdapterResult {
	switch d.Outcome {
	case OutcomeAllow, OutcomeAllowWithRedaction:
		return AdapterResult{Allow: true, Decision: d}
	case OutcomeDeny:
		if d.Reason == ReasonPolicyTimeout {
			return AdapterResult{Decision: d, Err: core.New(core.POLICY_TIMEOUT, "policy evaluation timed out")}
		}
		return AdapterResult{Decision: d, Err: core.New(core.PERMISSION_DENIED, string(d.Reason))}
	case OutcomeRateLimited:
		return AdapterResult{Decision: d, Err: core.New(core.RATE_LIMITED, "rate limit exceeded")}
	case OutcomeApprovalRequired:
		msg := fmt.Sprintf("approval required: %s", d.ApprovalID)
		return AdapterResult{Decision: d, Err: core.New(core.APPROVAL_REQUIRED, msg)}
	default:
		return AdapterResult{Decision: d, Err: core.New(core.INTERNAL_ERROR, "unspecified outcome")}
	}
}
