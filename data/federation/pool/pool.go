// Package pool bounds backend permits and schedules them fairly: interactive
// before batch, round-robin across swarms, FIFO within one, with a bounded queue.
package pool

import (
	"context"
	"errors"
	"sync"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type Key struct {
	Tenant string
	Source string
}

const defaultQueueMax = 256

type waiter struct {
	ready   chan struct{}
	swarm   string
	granted bool
}

// ring is a per-class round-robin of per-swarm FIFOs.
type ring struct {
	order  []string
	fifos  map[string][]*waiter
	queued int
}

func (r *ring) push(w *waiter) {
	if r.fifos == nil {
		r.fifos = map[string][]*waiter{}
	}
	if _, ok := r.fifos[w.swarm]; !ok {
		r.order = append(r.order, w.swarm)
	}
	r.fifos[w.swarm] = append(r.fifos[w.swarm], w)
	r.queued++
}

func (r *ring) pop() *waiter {
	for len(r.order) > 0 {
		swarm := r.order[0]
		fifo := r.fifos[swarm]
		if len(fifo) == 0 {
			delete(r.fifos, swarm)
			r.order = r.order[1:]
			continue
		}
		w := fifo[0]
		fifo[0] = nil
		rest := fifo[1:]
		r.queued--
		if len(rest) == 0 {
			delete(r.fifos, swarm)
			r.order = r.order[1:]
		} else {
			r.fifos[swarm] = rest
			r.order = append(r.order[1:], swarm)
		}
		return w
	}
	return nil
}

func (r *ring) remove(w *waiter) {
	fifo := r.fifos[w.swarm]
	for i, cand := range fifo {
		if cand == w {
			copy(fifo[i:], fifo[i+1:])
			fifo[len(fifo)-1] = nil
			rest := fifo[:len(fifo)-1]
			r.queued--
			if len(rest) == 0 {
				delete(r.fifos, w.swarm)
				for j, s := range r.order {
					if s == w.swarm {
						r.order = append(r.order[:j], r.order[j+1:]...)
						break
					}
				}
			} else {
				r.fifos[w.swarm] = rest
			}
			return
		}
	}
}

type state struct {
	limit       int
	inflight    int
	interactive ring
	batch       ring
}

func (s *state) queued() int { return s.interactive.queued + s.batch.queued }

func (s *state) next() *waiter {
	if w := s.interactive.pop(); w != nil {
		return w
	}
	return s.batch.pop()
}

// Pool is safe for concurrent use.
type Pool struct {
	mu           sync.Mutex
	defaultLimit int
	queueMax     int
	limits       map[Key]int
	states       map[Key]*state
}

// New requires defaultLimit > 0.
func New(defaultLimit int) (*Pool, error) {
	if defaultLimit <= 0 {
		return nil, errors.New("pool: default limit must be > 0")
	}
	return &Pool{defaultLimit: defaultLimit, queueMax: defaultQueueMax, limits: map[Key]int{}, states: map[Key]*state{}}, nil
}

// SetQueueMax ignores non-positive values; the queue is never unbounded.
func (p *Pool) SetQueueMax(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	p.queueMax = n
	p.mu.Unlock()
}

// SetLimit is ignored after the key's first use and for non-positive values.
func (p *Pool) SetLimit(k Key, n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, used := p.states[k]; used {
		return
	}
	p.limits[k] = n
}

func (p *Pool) state(k Key) *state {
	if st, ok := p.states[k]; ok {
		return st
	}
	n := p.limits[k]
	if n <= 0 {
		n = p.defaultLimit
	}
	st := &state{limit: n}
	p.states[k] = st
	return st
}

func (p *Pool) Acquire(ctx context.Context, k Key, class agent.Class, swarm string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	st := p.state(k)
	if st.inflight < st.limit {
		st.inflight++
		p.mu.Unlock()
		return p.releaseFunc(k), nil
	}
	if st.queued() >= p.queueMax {
		p.mu.Unlock()
		return nil, core.New(core.RATE_LIMITED, "pool_queue_full")
	}
	w := &waiter{ready: make(chan struct{}), swarm: swarm}
	if class == agent.ClassInteractive {
		st.interactive.push(w)
	} else {
		st.batch.push(w)
	}
	p.mu.Unlock()

	select {
	case <-w.ready:
		return p.releaseFunc(k), nil
	case <-ctx.Done():
		p.mu.Lock()
		granted := w.granted
		if !granted {
			st.interactive.remove(w)
			st.batch.remove(w)
		}
		p.mu.Unlock()
		if granted {
			// The grant raced our ctx: hand the permit straight on.
			p.release(k)
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, core.New(core.RATE_LIMITED, "pool_wait_deadline")
		}
		return nil, ctx.Err()
	}
}

func (p *Pool) releaseFunc(k Key) func() {
	var once sync.Once
	return func() { once.Do(func() { p.release(k) }) }
}

// release hands the permit to the next waiter or frees it; a grant leaves
// inflight unchanged.
func (p *Pool) release(k Key) {
	p.mu.Lock()
	st, ok := p.states[k]
	if !ok {
		p.mu.Unlock()
		return
	}
	if w := st.next(); w != nil {
		w.granted = true
		close(w.ready)
		p.mu.Unlock()
		return
	}
	st.inflight--
	p.mu.Unlock()
}

func (p *Pool) InFlight(k Key) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st, ok := p.states[k]; ok {
		return st.inflight
	}
	return 0
}

func (p *Pool) Queued(k Key) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st, ok := p.states[k]; ok {
		return st.queued()
	}
	return 0
}

func (p *Pool) Totals() (inflight, queued int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, st := range p.states {
		inflight += st.inflight
		queued += st.queued()
	}
	return inflight, queued
}
