package base

import (
	"context"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Clock func() time.Time

// RateLimit is a per-source token bucket; capacity 0 disables it.
type RateLimit struct {
	mu       sync.Mutex
	tokens   float64
	capacity float64
	rate     float64
	last     time.Time
	clock    Clock
}

func NewRateLimit(capacity, rate int, clock Clock) *RateLimit {
	if clock == nil {
		clock = time.Now
	}
	return &RateLimit{
		tokens:   float64(capacity),
		capacity: float64(capacity),
		rate:     float64(rate),
		last:     clock(),
		clock:    clock,
	}
}

func (r *RateLimit) Allow() bool {
	if r.capacity == 0 {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clock()
	elapsed := now.Sub(r.last).Seconds()
	if elapsed > 0 {
		r.tokens += elapsed * r.rate
		if r.tokens > r.capacity {
			r.tokens = r.capacity
		}
		r.last = now
	}
	if r.tokens >= 1 {
		r.tokens--
		return true
	}
	return false
}

// Wait fast-fails with RATE_LIMITED so retries do not pin goroutines behind the limiter.
func (r *RateLimit) Wait(ctx context.Context) *core.Error {
	if r.capacity == 0 {
		return nil
	}
	if r.Allow() {
		return nil
	}
	return core.Wrap(core.RATE_LIMITED, nil, core.Field{Key: "retry_after_ms", Value: r.retryAfterMs()})
}

func (r *RateLimit) WaitNonBlocking(ctx context.Context) *core.Error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.RATE_LIMITED, err, core.Field{Key: "retry_after_ms", Value: r.retryAfterMs()})
	}
	return r.Wait(ctx)
}

func (r *RateLimit) retryAfterMs() int64 {
	const millisPerSecond = 1000
	if r.rate <= 0 {
		return millisPerSecond
	}
	return int64(millisPerSecond / r.rate)
}
