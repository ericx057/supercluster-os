package mysql

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

type fakeDriver struct {
	errOpen    error
	lastConfig MyConfig
}

func (d *fakeDriver) Open(_ context.Context, cfg MyConfig) (Pool, error) {
	if d.errOpen != nil {
		return nil, d.errOpen
	}
	d.lastConfig = cfg
	return &fakePool{}, nil
}

func (d *fakeDriver) Tag() string { return "go-sql-driver/mysql" }

type fakePool struct {
	mu         sync.Mutex
	closed     bool
	errAcquire error
	errClose   error
	acquired   atomic.Int32
}

func (p *fakePool) Acquire(_ context.Context) (Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.errAcquire != nil {
		return nil, p.errAcquire
	}
	p.acquired.Add(1)
	return &fakeConn{pool: p}, nil
}

func (p *fakePool) Stat() PoolStat {
	return PoolStat{
		MaxConns:      10,
		AcquiredConns: p.acquired.Load(),
	}
}

func (p *fakePool) Close(_ context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return p.errClose
}

var connIDCounter atomic.Uint64

type fakeConn struct {
	pool      *fakePool
	id        uint64
	closed    bool
	errExec   error
	errQuery  error
	errBegin  error
	errPrep   error
	errClose  error
	prepared  []string
	execCalls atomic.Int32
}

func newFakeConn() *fakeConn {
	return &fakeConn{id: connIDCounter.Add(1)}
}

func (c *fakeConn) ConnID() uint64 { return c.id }

func (c *fakeConn) ExecContext(_ context.Context, _ string, _ ...any) (int64, error) {
	if c.errExec != nil {
		return 0, c.errExec
	}
	c.execCalls.Add(1)
	return 0, nil
}

func (c *fakeConn) QueryContext(_ context.Context, _ string, _ ...any) (Rows, error) {
	if c.errQuery != nil {
		return nil, c.errQuery
	}
	return &fakeRows{}, nil
}

func (c *fakeConn) PrepareContext(_ context.Context, q string) error {
	if c.errPrep != nil {
		return c.errPrep
	}
	c.prepared = append(c.prepared, q)
	return nil
}

func (c *fakeConn) BeginTx(_ context.Context, _ TxOptions) (Tx, error) {
	if c.errBegin != nil {
		return nil, c.errBegin
	}
	return &fakeTx{}, nil
}

func (c *fakeConn) Close() error {
	c.closed = true
	if c.pool != nil {
		c.pool.acquired.Add(-1)
	}
	return c.errClose
}

type fakeRows struct {
	cols []string
	err  error
}

func (r *fakeRows) Next() bool                 { return false }
func (r *fakeRows) Scan(_ ...any) error        { return nil }
func (r *fakeRows) Columns() ([]string, error) { return r.cols, nil }
func (r *fakeRows) Err() error                 { return r.err }
func (r *fakeRows) Close() error               { return nil }

type fakeTx struct {
	errCommit   error
	errRollback error
	errExec     error
	errQuery    error
}

func (t *fakeTx) ExecContext(_ context.Context, _ string, _ ...any) (int64, error) {
	if t.errExec != nil {
		return 0, t.errExec
	}
	return 0, nil
}

func (t *fakeTx) QueryContext(_ context.Context, _ string, _ ...any) (Rows, error) {
	if t.errQuery != nil {
		return nil, t.errQuery
	}
	return &fakeRows{}, nil
}

func (t *fakeTx) Commit() error   { return t.errCommit }
func (t *fakeTx) Rollback() error { return t.errRollback }

var _ Driver = (*fakeDriver)(nil)
var _ Pool = (*fakePool)(nil)
var _ Conn = (*fakeConn)(nil)
var _ Rows = (*fakeRows)(nil)
var _ Tx = (*fakeTx)(nil)

func TestFakeDriverInterfaceSatisfaction(t *testing.T) {
	t.Parallel()

	d := &fakeDriver{}

	if d.Tag() != "go-sql-driver/mysql" {
		t.Fatalf("Tag: want %q, got %q", "go-sql-driver/mysql", d.Tag())
	}

	poolIface, err := d.Open(context.Background(), MyConfig{})
	if err != nil {
		t.Fatalf("Open: unexpected error: %v", err)
	}
	if poolIface == nil {
		t.Fatal("Open: returned nil Pool")
	}

	pool, ok := poolIface.(*fakePool)
	if !ok {
		t.Fatalf("Open: returned %T, want *fakePool", poolIface)
	}

	conn, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: unexpected error: %v", err)
	}
	if conn == nil {
		t.Fatal("Acquire: returned nil Conn")
	}

	if _, err := conn.ExecContext(context.Background(), "SELECT 1"); err != nil {
		t.Fatalf("ExecContext: unexpected error: %v", err)
	}

	rows, err := conn.QueryContext(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatalf("QueryContext: unexpected error: %v", err)
	}
	if rows == nil {
		t.Fatal("QueryContext: returned nil Rows")
	}
	if rows.Next() {
		t.Fatal("Rows.Next: expected false on empty result, got true")
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close: unexpected error: %v", err)
	}

	tx, err := conn.BeginTx(context.Background(), TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx: unexpected error: %v", err)
	}
	if tx == nil {
		t.Fatal("BeginTx: returned nil Tx")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Tx.Commit: unexpected error: %v", err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Conn.Close: unexpected error: %v", err)
	}

	stat := pool.Stat()
	if stat.MaxConns != 10 {
		t.Fatalf("Stat.MaxConns: want 10, got %d", stat.MaxConns)
	}

	if err := pool.Close(context.Background()); err != nil {
		t.Fatalf("Pool.Close: unexpected error: %v", err)
	}
	if !pool.closed {
		t.Fatal("Pool.Close: fakePool.closed not set")
	}
}

func TestFakeDriver_OpenInjectsError(t *testing.T) {
	t.Parallel()
	injected := &injectedErr{msg: "boom"}
	d := &fakeDriver{errOpen: injected}
	_, err := d.Open(context.Background(), MyConfig{})
	if err != injected {
		t.Fatalf("Open: want injected error, got %v", err)
	}
}

func TestFakeConn_ConnIDsUnique(t *testing.T) {
	t.Parallel()
	a := newFakeConn()
	b := newFakeConn()
	if a.ConnID() == b.ConnID() {
		t.Fatalf("ConnID collision: a=%d b=%d", a.ConnID(), b.ConnID())
	}
}

type injectedErr struct{ msg string }

func (e *injectedErr) Error() string { return e.msg }
