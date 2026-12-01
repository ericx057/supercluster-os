// Package cache is a bounded LRU+TTL map; governance isolation lives in the
// caller's key, not here.
package cache

import (
	"container/list"
	"errors"
	"sync"
	"time"
)

const (
	// MaxBytes bounds the approximate bytes retained across all entries.
	MaxBytes = 256 << 20
	// MaxEntryBytes is the largest single value retained; a larger one is not cached.
	MaxEntryBytes = 16 << 20
)

// Cache is an LRU with per-entry TTL, bounded by entry count and by the
// caller-estimated bytes of its values. Safe for concurrent use.
type Cache struct {
	mu  sync.Mutex
	max int
	ttl time.Duration
	now func() time.Time
	ll  *list.List
	idx map[string]*list.Element

	maxBytes, maxEntry, used int64
}

type entry struct {
	key  string
	val  any
	exp  time.Time
	size int64
}

// New constructs a Cache; max, ttl and now are all required (fail-closed).
func New(max int, ttl time.Duration, now func() time.Time) (*Cache, error) {
	if max <= 0 || ttl <= 0 || now == nil {
		return nil, errors.New("cache: max>0, ttl>0 and now are required")
	}
	return &Cache{
		max: max, ttl: ttl, now: now, ll: list.New(), idx: map[string]*list.Element{},
		maxBytes: MaxBytes, maxEntry: MaxEntryBytes,
	}, nil
}

// remove must be called with c.mu held.
func (c *Cache) remove(el *list.Element) {
	en := c.ll.Remove(el).(*entry)
	delete(c.idx, en.key)
	c.used -= en.size
}

func (c *Cache) Get(key string) (any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.idx[key]
	if !ok {
		return nil, false
	}
	en := el.Value.(*entry)
	if c.now().After(en.exp) {
		c.remove(el)
		return nil, false
	}
	c.ll.MoveToFront(el)
	return en.val, true
}

func (c *Cache) Put(key string, val any) { c.PutSized(key, val, 0) }

// PutSized stores val under key, refreshing TTL and evicting LRU past the entry
// or byte bound. A val over the per-entry budget is not kept, nor is the one it replaces.
func (c *Cache) PutSized(key string, val any, size int64) {
	if size < 0 {
		size = 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.idx[key]; ok {
		c.remove(el)
	}
	if size > c.maxEntry {
		return
	}
	for c.ll.Len() > 0 && (c.ll.Len() >= c.max || c.used+size > c.maxBytes) {
		c.remove(c.ll.Back())
	}
	c.idx[key] = c.ll.PushFront(&entry{key: key, val: val, exp: c.now().Add(c.ttl), size: size})
	c.used += size
}

func (c *Cache) Flush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	c.idx = map[string]*list.Element{}
	c.used = 0
}

func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}
