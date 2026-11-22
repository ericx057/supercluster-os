package dynamodb

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type dynamoAdmission struct {
	sem chan struct{}
}

const admissionRetryAfter = "100ms"

func newDynamoAdmission(maxInFlight int) *dynamoAdmission {
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}
	return &dynamoAdmission{sem: make(chan struct{}, maxInFlight)}
}

// Never blocks. A cancelled ctx returns QUERY_TIMEOUT rather than RATE_LIMITED.
func (a *dynamoAdmission) Acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	select {
	case a.sem <- struct{}{}:
		return nil
	default:
		return core.Wrap(core.RATE_LIMITED, nil,
			core.Field{Key: "retry_after", Value: admissionRetryAfter},
			core.Field{Key: "reason", Value: "max_in_flight_exceeded"},
		)
	}
}

// Safe to defer even when Acquire failed.
func (a *dynamoAdmission) Release() {
	select {
	case <-a.sem:
	default:
	}
}

func (a *dynamoAdmission) Capacity() int { return cap(a.sem) }

func (a *dynamoAdmission) InFlight() int { return len(a.sem) }
