package graphql

import (
	"context"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const retryAfterMillis = 1000

type admission struct {
	max      int
	inflight atomic.Int32
}

func newAdmission(max int) *admission {
	if max <= 0 {
		return &admission{max: 0}
	}
	return &admission{max: max}
}

// Acquire never blocks: over the cap it fails fast with RATE_LIMITED.
func (a *admission) Acquire(_ context.Context) *core.Error {
	if a.max == 0 {
		return nil
	}
	cur := a.inflight.Add(1)
	if int(cur) > a.max {
		a.inflight.Add(-1)
		return core.Wrap(core.RATE_LIMITED, nil, core.Field{Key: "retry_after_ms", Value: retryAfterMillis})
	}
	return nil
}

func (a *admission) Release() {
	if a.max == 0 {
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

func (a *admission) Inflight() int { return int(a.inflight.Load()) }
