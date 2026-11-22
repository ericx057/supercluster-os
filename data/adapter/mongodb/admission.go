package mongodb

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type mongoAdmission struct {
	sem chan struct{}
}

func newMongoAdmission(maxInFlight int) *mongoAdmission {
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}
	return &mongoAdmission{sem: make(chan struct{}, maxInFlight)}
}

func (a *mongoAdmission) Acquire(ctx context.Context) error {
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

func (a *mongoAdmission) Release() {
	select {
	case <-a.sem:
	default:
	}
}

func (a *mongoAdmission) Capacity() int { return cap(a.sem) }

func (a *mongoAdmission) InFlight() int { return len(a.sem) }
