package grpc

import (
	"context"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const rateLimitedRetryAfterMs = 1000

type admission struct {
	limit    int
	inflight atomic.Int32
}

func newAdmission(limit int) *admission {
	if limit <= 0 {
		return &admission{limit: 0}
	}
	return &admission{limit: limit}
}

// Acquire never blocks: over the cap it fails fast with RATE_LIMITED.
func (a *admission) Acquire(_ context.Context) error {
	if a.limit == 0 {
		return nil
	}
	cur := a.inflight.Add(1)
	if int(cur) > a.limit {
		a.inflight.Add(-1)
		return core.Wrap(core.RATE_LIMITED, nil,
			core.Field{Key: "retry_after_ms", Value: rateLimitedRetryAfterMs})
	}
	return nil
}

func (a *admission) Release() {
	if a.limit == 0 {
		return
	}
	for {
		cur := a.inflight.Load()
		if cur == 0 {
			return
		}
		if a.inflight.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (a *admission) Inflight() int {
	return int(a.inflight.Load())
}
