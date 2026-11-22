package mysql

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type myAdmission struct {
	sem chan struct{}
}

func newMyAdmission(maxInFlight int) *myAdmission {
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}
	return &myAdmission{
		sem: make(chan struct{}, maxInFlight),
	}
}

func (a *myAdmission) Acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	select {
	case a.sem <- struct{}{}:
		return nil
	default:
		return core.Wrap(core.RATE_LIMITED, nil,
			core.Field{Key: "retry_after", Value: "100ms"},
			core.Field{Key: "reason", Value: "max_in_flight_exceeded"},
		)
	}
}

func (a *myAdmission) Release() {
	select {
	case <-a.sem:
	default:
	}
}

func (a *myAdmission) Capacity() int { return cap(a.sem) }

func (a *myAdmission) InFlight() int { return len(a.sem) }
