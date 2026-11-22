package grpc

import (
	"context"
	"time"
)

// A caller deadline tighter than timeout is preserved.
func withStatementTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < timeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}
