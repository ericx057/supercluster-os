package mysql

import (
	"context"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type adapterTestObserver struct{}

func (o *adapterTestObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (o *adapterTestObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}
func (o *adapterTestObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type adapterTestSandbox struct{}

func (s *adapterTestSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type recordingTx struct {
	mu          sync.Mutex
	execQueries []string
	errExec     error
	commitCalls int
	rollbackCnt int
}

func (t *recordingTx) ExecContext(_ context.Context, q string, _ ...any) (int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.execQueries = append(t.execQueries, q)
	if t.errExec != nil {
		return 0, t.errExec
	}
	return 0, nil
}

func (t *recordingTx) QueryContext(_ context.Context, _ string, _ ...any) (Rows, error) {
	return &fakeRows{}, nil
}

func (t *recordingTx) Commit() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.commitCalls++
	return nil
}

func (t *recordingTx) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rollbackCnt++
	return nil
}

func (t *recordingTx) recordedQueries() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, len(t.execQueries))
	copy(out, t.execQueries)
	return out
}

type recordingConn struct {
	mu          sync.Mutex
	id          uint64
	closed      bool
	execQueries []string
	execArgs    [][]any
	tx          Tx
	beginErr    error
	beginOpts   []TxOptions
	closeFn     func()
}

func (c *recordingConn) lastBeginOpts() (TxOptions, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.beginOpts) == 0 {
		return TxOptions{}, false
	}
	return c.beginOpts[len(c.beginOpts)-1], true
}

func (c *recordingConn) ConnID() uint64 { return c.id }

func (c *recordingConn) ExecContext(_ context.Context, q string, args ...any) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.execQueries = append(c.execQueries, q)
	c.execArgs = append(c.execArgs, args)
	return 0, nil
}

func (c *recordingConn) QueryContext(_ context.Context, _ string, _ ...any) (Rows, error) {
	return &fakeRows{}, nil
}

func (c *recordingConn) PrepareContext(_ context.Context, _ string) error { return nil }

func (c *recordingConn) BeginTx(_ context.Context, opts TxOptions) (Tx, error) {
	c.mu.Lock()
	c.beginOpts = append(c.beginOpts, opts)
	c.mu.Unlock()
	if c.beginErr != nil {
		return nil, c.beginErr
	}
	if c.tx != nil {
		return c.tx, nil
	}
	return &recordingTx{}, nil
}

func (c *recordingConn) Close() error {
	c.mu.Lock()
	c.closed = true
	cb := c.closeFn
	c.mu.Unlock()
	if cb != nil {
		cb()
	}
	return nil
}

func (c *recordingConn) recordedQueries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.execQueries))
	copy(out, c.execQueries)
	return out
}

func (c *recordingConn) recordedArgs() [][]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]any, len(c.execArgs))
	for i, a := range c.execArgs {
		cp := make([]any, len(a))
		copy(cp, a)
		out[i] = cp
	}
	return out
}

type recordingPool struct {
	mu           sync.Mutex
	conns        []*recordingConn
	acquireCount int
	closeCalls   int
	stat         PoolStat
	errAcquire   error
	errClose     error
	closed       bool
}

func (p *recordingPool) Acquire(_ context.Context) (Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.errAcquire != nil {
		return nil, p.errAcquire
	}
	idx := p.acquireCount
	p.acquireCount++
	if idx < len(p.conns) {
		return p.conns[idx], nil
	}

	c := &recordingConn{id: uint64(1000 + idx)}
	p.conns = append(p.conns, c)
	return c, nil
}

func (p *recordingPool) Stat() PoolStat { return p.stat }

func (p *recordingPool) Close(_ context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closeCalls++
	p.closed = true
	return p.errClose
}

func (p *recordingPool) acquireCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.acquireCount
}

func (p *recordingPool) closeCallCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closeCalls
}

type recordingDriver struct {
	mu        sync.Mutex
	pool      *recordingPool
	openCalls int
	openErr   error
	lastCfg   MyConfig
}

func (d *recordingDriver) Open(_ context.Context, cfg MyConfig) (Pool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.openCalls++
	d.lastCfg = cfg
	if d.openErr != nil {
		return nil, d.openErr
	}
	if d.pool == nil {
		d.pool = &recordingPool{}
	}
	return d.pool, nil
}

func (d *recordingDriver) Tag() string { return "go-sql-driver/mysql" }

func (d *recordingDriver) openCallCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.openCalls
}
