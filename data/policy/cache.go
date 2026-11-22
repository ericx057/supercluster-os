package policy

import (
	"container/list"
	"sync"
)

const DefaultDecisionCacheCapacity = 4096

type DecisionCache interface {
	Get(key string) (Decision, bool)
	Put(key string, d Decision)
	InvalidateAll()
}

type memoryDecisionCache struct {
	mu       sync.Mutex
	capacity int
	order    *list.List
	entries  map[string]*list.Element
}

type cacheEntry struct {
	key      string
	decision Decision
}

func NewMemoryDecisionCache() DecisionCache {
	return NewMemoryDecisionCacheWithCapacity(DefaultDecisionCacheCapacity)
}

// A non-positive capacity falls back to DefaultDecisionCacheCapacity.
func NewMemoryDecisionCacheWithCapacity(capacity int) DecisionCache {
	if capacity <= 0 {
		capacity = DefaultDecisionCacheCapacity
	}
	return &memoryDecisionCache{
		capacity: capacity,
		order:    list.New(),
		entries:  make(map[string]*list.Element, capacity),
	}
}

func (c *memoryDecisionCache) Get(key string) (Decision, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return Decision{}, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*cacheEntry).decision, true
}

func (c *memoryDecisionCache) Put(key string, d Decision) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		el.Value.(*cacheEntry).decision = d
		c.order.MoveToFront(el)
		return
	}
	el := c.order.PushFront(&cacheEntry{key: key, decision: d})
	c.entries[key] = el
	if c.order.Len() > c.capacity {
		oldest := c.order.Back()
		if oldest != nil {
			c.order.Remove(oldest)
			delete(c.entries, oldest.Value.(*cacheEntry).key)
		}
	}
}

func (c *memoryDecisionCache) InvalidateAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order.Init()
	c.entries = make(map[string]*list.Element, c.capacity)
}
