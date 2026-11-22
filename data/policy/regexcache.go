package policy

import (
	"container/list"
	"regexp"
	"sync"
)

const DefaultRegexCacheCapacity = 1024

type regexEntry struct {
	pattern string
	re      *regexp.Regexp
}

type boundedRegexCache struct {
	mu       sync.Mutex
	capacity int
	order    *list.List
	entries  map[string]*list.Element
}

func newBoundedRegexCache(capacity int) *boundedRegexCache {
	if capacity <= 0 {
		capacity = DefaultRegexCacheCapacity
	}
	return &boundedRegexCache{
		capacity: capacity,
		order:    list.New(),
		entries:  make(map[string]*list.Element, capacity),
	}
}

// Compile errors are not cached.
func (c *boundedRegexCache) Get(pattern string) (*regexp.Regexp, error) {
	c.mu.Lock()
	if el, ok := c.entries[pattern]; ok {
		c.order.MoveToFront(el)
		re := el.Value.(*regexEntry).re
		c.mu.Unlock()
		return re, nil
	}
	c.mu.Unlock()

	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[pattern]; ok {
		c.order.MoveToFront(el)
		return el.Value.(*regexEntry).re, nil
	}
	el := c.order.PushFront(&regexEntry{pattern: pattern, re: re})
	c.entries[pattern] = el
	if c.order.Len() > c.capacity {
		oldest := c.order.Back()
		if oldest != nil {
			c.order.Remove(oldest)
			delete(c.entries, oldest.Value.(*regexEntry).pattern)
		}
	}
	return re, nil
}

var sharedRegexCache = newBoundedRegexCache(DefaultRegexCacheCapacity)
