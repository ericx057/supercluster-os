package faultinject

import (
	"context"

	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

func WithHarness(ctx context.Context, h *Harness) context.Context {
	return private.WithHarness(ctx, h)
}

// Midpoint fires SeamQueryMid when ctx carries a Harness and is a no-op
// otherwise, so adapters may call it unconditionally between work units.
func Midpoint(ctx context.Context, info SeamInfo) (Action, error) {
	return private.Midpoint(ctx, info)
}
