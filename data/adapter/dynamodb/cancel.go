package dynamodb

import (
	"context"
	"time"
)

type dynamoCancel struct {
	timeout time.Duration
}

func newDynamoCancel(timeout time.Duration) *dynamoCancel {
	return &dynamoCancel{timeout: timeout}
}

func (w *dynamoCancel) Arm(ctx context.Context) (context.Context, context.CancelFunc) {
	if w == nil || w.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, w.timeout)
}

func (w *dynamoCancel) Timeout() time.Duration {
	if w == nil {
		return 0
	}
	return w.timeout
}
