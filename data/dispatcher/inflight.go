package dispatcher

import (
	"context"
	"fmt"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type dispatchFlight struct {
	mu    sync.Mutex
	calls map[string]*dispatchCall
}

type dispatchCall struct {
	done chan struct{}
	res  core.Result
	err  error
}

func (g *dispatchFlight) do(ctx context.Context, key string, fn func() (core.Result, error)) (core.Result, bool, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[string]*dispatchCall{}
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.res, true, c.err
		case <-ctx.Done():
			return core.Result{}, false, core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		}
	}
	c := &dispatchCall{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			c.err = fmt.Errorf("dispatcher: coalesced execution panicked: %v", r)
			g.mu.Lock()
			delete(g.calls, key)
			g.mu.Unlock()
			close(c.done)
			panic(r)
		}
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()
	c.res, c.err = fn()
	return c.res, false, c.err
}
