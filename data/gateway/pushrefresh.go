package gateway

import (
	"context"
	"time"
)

type PushRefreshOptions struct {
	// Floor is the staleness ceiling when no signal arrives.
	Floor time.Duration
	// MinInterval coalesces signals and is the worst-case latency of a pushed change.
	MinInterval time.Duration
	MaxBackoff  time.Duration
}

const defaultMaxBackoffIntervals = 30

func (o PushRefreshOptions) withDefaults() PushRefreshOptions {
	if o.MinInterval <= 0 {
		o.MinInterval = time.Second
	}
	if o.Floor < o.MinInterval {
		// A floor below the coalescing window is just polling.
		o.Floor = o.MinInterval
	}
	if o.MaxBackoff < o.MinInterval {
		o.MaxBackoff = defaultMaxBackoffIntervals * o.MinInterval
	}
	return o
}

// Signals only speed up the floor poll, so a dead watch cannot freeze a security cache.
// Errors are never returned: the refreshed cache fails closed on staleness itself.
func PushRefresh(ctx context.Context, refresh func(context.Context) error, signals <-chan struct{}, o PushRefreshOptions) {
	if refresh == nil {
		return
	}
	o = o.withDefaults()
	// Counted in ticks rather than wall-clock deadlines so that one timer
	// drives both the coalescing window and the floor.
	floorTicks := int(o.Floor / o.MinInterval)
	if floorTicks < 1 {
		floorTicks = 1
	}
	maxPenalty := int(o.MaxBackoff / o.MinInterval)
	if maxPenalty < 1 {
		maxPenalty = 1
	}

	t := time.NewTicker(o.MinInterval)
	defer t.Stop()

	pending := false // a signal arrived and has not been served
	idle := 0        // ticks since the last refresh attempt
	penalty := 0     // ticks still to skip after a failure
	backoff := 0     // the penalty length to apply on the next failure

	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-signals:
			if !ok {
				// The watch closed for good; keep polling on the floor.
				signals = nil
				continue
			}
			pending = true
		case <-t.C:
			idle++
			if penalty > 0 {
				penalty--
				continue
			}
			if !pending && idle < floorTicks {
				continue
			}
			wasPending := pending
			pending, idle = false, 0
			if err := refresh(ctx); err != nil {
				// Put the signal back; consuming it would delay the change until the floor.
				pending = wasPending
				if backoff == 0 {
					backoff = 1
				} else if backoff < maxPenalty {
					backoff *= 2
				}
				if backoff > maxPenalty {
					backoff = maxPenalty
				}
				penalty = backoff
				continue
			}
			backoff = 0
		}
	}
}
