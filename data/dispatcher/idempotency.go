package dispatcher

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const DefaultIdempotencyTTL = 24 * time.Hour

const DefaultIdempotencyCapacity = 8192

type IdempotencyRegistry interface {
	// An empty key never hits. On error callers must fail closed, not treat it as a miss,
	// or a restart could double-execute a non-idempotent mutation.
	Lookup(ctx context.Context, tenant, key string) (core.Result, bool, error)
	Store(ctx context.Context, tenant, key string, r core.Result)
}

func NewIdempotencyRegistry(capacity int, ttl time.Duration) *InMemoryIdempotency {
	if capacity <= 0 {
		capacity = DefaultIdempotencyCapacity
	}
	if ttl <= 0 {
		ttl = DefaultIdempotencyTTL
	}
	return &InMemoryIdempotency{
		capacity: capacity,
		ttl:      ttl,
		now:      time.Now,
		entries:  map[idemKey]*list.Element{},
		order:    list.New(),
	}
}

type idemKey struct {
	tenant string
	key    string
}

type idemEntry struct {
	key    idemKey
	result core.Result
	expiry time.Time
}

type InMemoryIdempotency struct {
	mu       sync.Mutex
	capacity int
	ttl      time.Duration
	now      func() time.Time
	entries  map[idemKey]*list.Element
	order    *list.List
}

func (r *InMemoryIdempotency) WithClock(now func() time.Time) *InMemoryIdempotency {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.now = now
	return r
}

func (r *InMemoryIdempotency) Lookup(_ context.Context, tenant, key string) (core.Result, bool, error) {
	if key == "" {
		return core.Result{}, false, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	elem, ok := r.entries[idemKey{tenant: tenant, key: key}]
	if !ok {
		return core.Result{}, false, nil
	}
	entry := elem.Value.(*idemEntry)
	if !r.now().Before(entry.expiry) {
		r.evict(elem)
		return core.Result{}, false, nil
	}
	r.order.MoveToFront(elem)
	return entry.result, true, nil
}

func (r *InMemoryIdempotency) Store(_ context.Context, tenant, key string, result core.Result) {
	if key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	k := idemKey{tenant: tenant, key: key}
	expiry := r.now().Add(r.ttl)
	if elem, ok := r.entries[k]; ok {
		entry := elem.Value.(*idemEntry)
		entry.result = result
		entry.expiry = expiry
		r.order.MoveToFront(elem)
		return
	}
	entry := &idemEntry{key: k, result: result, expiry: expiry}
	elem := r.order.PushFront(entry)
	r.entries[k] = elem
	for r.order.Len() > r.capacity {
		r.evict(r.order.Back())
	}
}

func (r *InMemoryIdempotency) evict(elem *list.Element) {
	if elem == nil {
		return
	}
	entry := elem.Value.(*idemEntry)
	delete(r.entries, entry.key)
	r.order.Remove(elem)
}
