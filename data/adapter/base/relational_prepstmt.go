package base

import "sync"

const defaultPrepStmtCap = 256

type PrepStmtRegistry struct {
	mu      sync.RWMutex
	perConn map[string]*prepConnList
	cap     int
}

func NewPrepStmtRegistry(perConnCap int) *PrepStmtRegistry {
	if perConnCap <= 0 {
		perConnCap = defaultPrepStmtCap
	}
	return &PrepStmtRegistry{
		perConn: make(map[string]*prepConnList),
		cap:     perConnCap,
	}
}

func (r *PrepStmtRegistry) Get(connID, sqlTemplate string) (any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.perConn[connID]
	if !ok {
		return nil, false
	}
	return c.get(sqlTemplate)
}

// Set evicts the connection's least-recently-used entry when the per-connection cap is reached.
func (r *PrepStmtRegistry) Set(connID, sqlTemplate string, handle any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.perConn[connID]
	if !ok {
		c = newPrepConnList(r.cap)
		r.perConn[connID] = c
	}
	c.set(sqlTemplate, handle)
}

// DropConn must be called when the connection closes, or stale handles are retained.
func (r *PrepStmtRegistry) DropConn(connID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.perConn, connID)
}

func (r *PrepStmtRegistry) Len(connID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.perConn[connID]
	if !ok {
		return 0
	}
	return c.len()
}

type prepConnList struct {
	cap  int
	m    map[string]*prepEntry
	head *prepEntry // most-recently-used
	tail *prepEntry // least-recently-used
}

type prepEntry struct {
	key    string
	handle any
	prev   *prepEntry
	next   *prepEntry
}

func newPrepConnList(cap int) *prepConnList {
	return &prepConnList{
		cap: cap,
		m:   make(map[string]*prepEntry),
	}
}

func (c *prepConnList) get(key string) (any, bool) {
	e, ok := c.m[key]
	if !ok {
		return nil, false
	}
	c.moveToHead(e)
	return e.handle, true
}

func (c *prepConnList) set(key string, handle any) {
	if e, ok := c.m[key]; ok {
		e.handle = handle
		c.moveToHead(e)
		return
	}
	if len(c.m) >= c.cap {
		c.evictTail()
	}
	e := &prepEntry{key: key, handle: handle}
	c.m[key] = e
	c.pushHead(e)
}

func (c *prepConnList) len() int {
	return len(c.m)
}

func (c *prepConnList) moveToHead(e *prepEntry) {
	if c.head == e {
		return
	}
	c.detach(e)
	c.pushHead(e)
}

func (c *prepConnList) pushHead(e *prepEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
	if c.tail == nil {
		c.tail = e
	}
}

func (c *prepConnList) detach(e *prepEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *prepConnList) evictTail() {
	if c.tail == nil {
		return
	}
	old := c.tail
	c.detach(old)
	delete(c.m, old.key)
}
