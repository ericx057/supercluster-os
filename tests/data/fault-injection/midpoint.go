package faultinjection

import (
	"context"
)

type ctxKey struct{}

var harnessKey = ctxKey{}

// A nil h behaves like no Harness.
func WithHarness(ctx context.Context, h *Harness) context.Context {
	return context.WithValue(ctx, harnessKey, h)
}

func harnessFromContext(ctx context.Context) *Harness {
	if ctx == nil {
		return nil
	}
	v := ctx.Value(harnessKey)
	if v == nil {
		return nil
	}
	h, _ := v.(*Harness)
	return h
}

// Midpoint fires SeamQueryMid when ctx carries a Harness and is allocation-free
// otherwise, so production adapters may call it unconditionally. info.Point is
// forced to SeamQueryMid.
func Midpoint(ctx context.Context, info SeamInfo) (Action, error) {
	h := harnessFromContext(ctx)
	if h == nil {
		return ActionPass, nil
	}
	info.Point = SeamQueryMid
	return h.Fire(ctx, SeamQueryMid, info)
}
