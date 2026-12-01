package policy

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type requestCallerKey struct{}

type requestCaller struct {
	caller Caller
	read   *Operation
	strips []string
}

// WithRequestCaller carries the per-request caller to in-adapter gates, which borrow only its Channel.
func WithRequestCaller(ctx context.Context, c Caller) context.Context {
	return context.WithValue(ctx, requestCallerKey{}, requestCaller{caller: c})
}

// WithAuthorizedRead records that an outer Gate.Check allowed c to read op's source and table.
// strips names excluded columns the outer plane needs to filter on and removes itself before release.
func WithAuthorizedRead(ctx context.Context, c Caller, op Operation, strips ...string) context.Context {
	return context.WithValue(ctx, requestCallerKey{}, requestCaller{caller: c, read: &op, strips: strips})
}

// PlaneStrips is the strips set of an outer-authorized read of op, else nil: the columns an
// in-adapter gate may pass through undropped because the outer plane strips them itself.
func PlaneStrips(ctx context.Context, static Caller, op Operation) []string {
	if _, authorized := InnerCaller(ctx, static, op); !authorized {
		return nil
	}
	rc, _ := ctx.Value(requestCallerKey{}).(requestCaller)
	return rc.strips
}

// InnerCaller is the identity an in-adapter gate evaluates op as. authorized=true only for a read
// of the exact source and table the outer gate allowed (as read or aggregate), in static's tenant.
func InnerCaller(ctx context.Context, static Caller, op Operation) (c Caller, authorized bool) {
	rc, ok := ctx.Value(requestCallerKey{}).(requestCaller)
	if !ok {
		return static, false
	}
	if rc.read != nil && rc.caller.TenantID == static.TenantID && outerReadCovers(*rc.read, op) {
		return rc.caller, true
	}
	static.Channel = rc.caller.Channel
	return static, false
}

func outerReadCovers(outer, inner Operation) bool {
	outerIsRead := outer.Verb == VerbRead || outer.Verb == VerbAggregate
	return inner.Verb == VerbRead && outerIsRead && outer.Source == inner.Source && outer.Table == inner.Table
}

// CheckInner is Check for an in-adapter gate, returning the caller it evaluated as. An outer-authorized
// read is not re-asked (a second approval case) but must still resolve to an allow for that caller.
func (g *Gate) CheckInner(ctx context.Context, op Operation, static Caller) (AdapterResult, Caller) {
	caller, authorized := InnerCaller(ctx, static, op)
	if !authorized {
		return g.Check(ctx, AdapterRequest{Op: op, Caller: caller}), caller
	}
	if g == nil || g.svc == nil {
		return AdapterResult{Err: core.New(core.INTERNAL_ERROR, "policy gate not configured")}, caller
	}
	effectiveOp := EffectiveInnerOp(ctx, static, op)
	d, ok, err := ResolveActiveDirectives(g.svc, caller, effectiveOp)
	if err != nil || !ok || columnScopeRefused(d, effectiveOp) {
		return AdapterResult{Err: core.New(core.PERMISSION_DENIED, string(ReasonOutOfScope))}, caller
	}
	outcome := OutcomeAllow
	if len(d.ColumnExclude) > 0 || d.RowFilter.Root.Op != core.FilterOpUnspecified {
		// Mandated directives make an adapter that recovers none fail closed.
		outcome = OutcomeAllowWithRedaction
	}
	return AdapterResult{Allow: true, Decision: Decision{Outcome: outcome}}, caller
}

// EffectiveInnerOp lifts an authorized inner read to the outer aggregate it serves, for directive
// recovery only. Never pass the result to CheckInner: unauthorized ops fall to the static caller.
func EffectiveInnerOp(ctx context.Context, static Caller, op Operation) Operation {
	if _, authorized := InnerCaller(ctx, static, op); !authorized {
		return op
	}
	if rc, _ := ctx.Value(requestCallerKey{}).(requestCaller); rc.read.Verb == VerbAggregate {
		op.Verb = VerbAggregate
	}
	return op
}
