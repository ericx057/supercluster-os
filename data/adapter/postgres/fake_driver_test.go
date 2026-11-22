package postgres

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type fakeDriver struct {
	closed bool
}

func (d *fakeDriver) Acquire(_ context.Context) (Conn, error) {
	return &fakeConn{}, nil
}

func (d *fakeDriver) Close() error {
	d.closed = true
	return nil
}

func (d *fakeDriver) Stat() PoolStat {
	return PoolStat{MaxConns: 10}
}

func (d *fakeDriver) Cancel(_ context.Context, _ uint32) error {
	return nil
}

type fakeConn struct {
	id       string
	pid      uint32
	released bool
}

func (c *fakeConn) ID() string { return c.id }

func (c *fakeConn) PID() uint32 { return c.pid }

func (c *fakeConn) Release() { c.released = true }

func (c *fakeConn) Exec(_ context.Context, _ string, _ []any) (int64, error) {
	return 0, nil
}

func (c *fakeConn) Query(_ context.Context, _ string, _ []any) (Rows, error) {
	return &fakeRows{}, nil
}

func (c *fakeConn) BeginTx(_ context.Context, _ base.TxnOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *fakeConn) Prepare(_ context.Context, _, _ string) error {
	return nil
}

type fakeRows struct {
	fields []FieldDescription
	err    error
}

func (r *fakeRows) Next() bool                            { return false }
func (r *fakeRows) Scan(_ ...any) error                   { return nil }
func (r *fakeRows) Values() ([]any, error)                { return nil, nil }
func (r *fakeRows) Err() error                            { return r.err }
func (r *fakeRows) Close() error                          { return nil }
func (r *fakeRows) FieldDescriptions() []FieldDescription { return r.fields }

type fakeTx struct{}

func (t *fakeTx) Commit(_ context.Context) error                           { return nil }
func (t *fakeTx) Rollback(_ context.Context) error                         { return nil }
func (t *fakeTx) Exec(_ context.Context, _ string, _ []any) (int64, error) { return 0, nil }
func (t *fakeTx) Query(_ context.Context, _ string, _ []any) (Rows, error) { return &fakeRows{}, nil }

var _ Driver = (*fakeDriver)(nil)
var _ Conn = (*fakeConn)(nil)
var _ Rows = (*fakeRows)(nil)
var _ Tx = (*fakeTx)(nil)

func TestFakeDriverInterfaceSatisfaction(t *testing.T) {
	t.Parallel()

	d := &fakeDriver{}

	conn, err := d.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: unexpected error: %v", err)
	}
	if conn == nil {
		t.Fatal("Acquire: returned nil Conn")
	}

	rows, err := conn.Query(context.Background(), "SELECT 1", nil)
	if err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
	if rows == nil {
		t.Fatal("Query: returned nil Rows")
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close: unexpected error: %v", err)
	}

	tx, err := conn.BeginTx(context.Background(), base.TxnOptions{})
	if err != nil {
		t.Fatalf("BeginTx: unexpected error: %v", err)
	}
	if tx == nil {
		t.Fatal("BeginTx: returned nil Tx")
	}

	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Tx.Commit: unexpected error: %v", err)
	}

	conn.Release()

	stat := d.Stat()
	if stat.MaxConns != 10 {
		t.Fatalf("Stat.MaxConns: want 10, got %d", stat.MaxConns)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	if !d.closed {
		t.Fatal("Close: fakeDriver.closed not set")
	}
}
