package base

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const goroutinesPerConn = 4

type Pool struct {
	capacity int
	wait     time.Duration
	sem      chan struct{}
	closed   atomic.Bool
	closeMu  sync.Mutex
	inflight atomic.Int32
}

// NewPool sizes capacity at goroutinesPerConn x connPoolSize and panics if connPoolSize <= 0.
func NewPool(connPoolSize int, wait time.Duration) *Pool {
	if connPoolSize <= 0 {
		panic("base: NewPool requires connPoolSize > 0")
	}
	if wait < 0 {
		wait = 0
	}
	capacity := connPoolSize * goroutinesPerConn
	return &Pool{
		capacity: capacity,
		wait:     wait,
		sem:      make(chan struct{}, capacity),
	}
}

func (p *Pool) Capacity() int { return p.capacity }

func (p *Pool) Inflight() int { return int(p.inflight.Load()) }

// Close is idempotent; later submissions return SOURCE_UNAVAILABLE.
func (p *Pool) Close() {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed.Swap(true) {
		return
	}
}

var errPoolClosed = errors.New("base: pool closed")

func (p *Pool) Submit(ctx context.Context, fn func()) error {
	if p.closed.Load() {
		return core.Wrap(core.SOURCE_UNAVAILABLE, errPoolClosed)
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.RATE_LIMITED, err, core.Field{Key: "reason", Value: "ctx_cancelled"})
	}

	select {
	case p.sem <- struct{}{}:
		p.spawn(fn)
		return nil
	default:
	}

	timer := time.NewTimer(p.wait)
	defer timer.Stop()
	select {
	case p.sem <- struct{}{}:
		p.spawn(fn)
		return nil
	case <-timer.C:
		return core.Wrap(core.RATE_LIMITED, nil, core.Field{Key: "reason", Value: "pool_full"})
	case <-ctx.Done():
		return core.Wrap(core.RATE_LIMITED, ctx.Err(), core.Field{Key: "reason", Value: "ctx_cancelled"})
	}
}

// spawn shields fn from panics so a misbehaving adapter cannot starve the pool.
func (p *Pool) spawn(fn func()) {
	p.inflight.Add(1)
	go func() {
		defer func() {
			<-p.sem
			p.inflight.Add(-1)
			if r := recover(); r != nil {
				_ = r // swallowed: the caller already returned from Submit
			}
		}()
		fn()
	}()
}
