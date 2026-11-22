package federation

import (
	"context"
	"fmt"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/result"
)

// flightResult excludes provenance: every caller emits its own.
type flightResult struct {
	recs    []FederatedRecord
	sha     string
	sources []string
	// truncated is a property of the read, so it travels with the cache entry.
	truncated bool
	// joinedRightSource owns the `<source>__<column>` keys; empty without a join.
	joinedRightSource string
	// kinds is each record key's column kind, shared read-only with every follower and cache hit.
	kinds       map[string]result.ColumnKind
	originKinds map[RecordOrigin]map[string]result.ColumnKind
	// agg, aggSpec and inputSHA are set on an aggregate read; inputSHA hashes the leg rows it ran over.
	agg      *AggregateResult
	aggSpec  *AggregateSpec
	inputSHA string
}

// size estimates retained bytes for the result cache's byte budget.
func (r flightResult) size() int64 {
	const rowOverhead, fieldOverhead = 96, 48
	var n int64
	for _, rec := range r.recs {
		n += rowOverhead
		for k, v := range rec.Fields {
			n += fieldOverhead + int64(len(k)+len(v))
		}
	}
	if r.agg != nil {
		for _, g := range r.agg.Groups {
			n += rowOverhead
			for _, v := range g.Keys {
				n += fieldOverhead + int64(len(v.Text))
			}
			for _, v := range g.Metrics {
				n += fieldOverhead + int64(len(v.Text))
			}
		}
	}
	return n
}

type flightCall struct {
	done chan struct{}
	res  flightResult
	err  error
}

type flightGroup struct {
	mu    sync.Mutex
	calls map[string]*flightCall
}

// do runs fn once per key among concurrent callers; shared marks a follower.
// Panic-safe: waiters are woken with a typed error.
func (g *flightGroup) do(ctx context.Context, key string, fn func() (flightResult, error)) (flightResult, bool, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[string]*flightCall{}
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.res, true, c.err
		case <-ctx.Done():
			return flightResult{}, true, ctx.Err()
		}
	}
	c := &flightCall{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			c.err = fmt.Errorf("federation: coalesced execution panicked: %v", r)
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
