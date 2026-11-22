package s3

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type s3Admission struct {
	sem chan struct{}
}

const admissionRetryAfter = "100ms"

func newS3Admission(maxInFlight int) *s3Admission {
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}
	return &s3Admission{sem: make(chan struct{}, maxInFlight)}
}

// Never blocks. A cancelled ctx returns QUERY_TIMEOUT rather than RATE_LIMITED.
func (a *s3Admission) Acquire(ctx context.Context) error {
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
func (a *s3Admission) Release() {
	select {
	case <-a.sem:
	default:
	}
}

func (a *s3Admission) Capacity() int { return cap(a.sem) }

func (a *s3Admission) InFlight() int { return len(a.sem) }
