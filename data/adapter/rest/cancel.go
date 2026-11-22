package rest

import (
	"context"
	"time"
)

// A caller deadline tighter than budget is preserved.
func withStatementTimeout(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget <= 0 {
		return ctx, func() {}
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < budget {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, budget)
}
