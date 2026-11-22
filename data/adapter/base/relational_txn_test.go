package base_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeTx struct {
	commits    atomic.Int32
	rollbacks  atomic.Int32
	commitErr  error
	rollbackEr error
}

func (t *fakeTx) Commit(_ context.Context) error {
	t.commits.Add(1)
	return t.commitErr
}

func (t *fakeTx) Rollback(_ context.Context) error {
	t.rollbacks.Add(1)
	return t.rollbackEr
}

type fakeDriver struct {
	mu        atomic.Value
	beginErr  error
	txFactory func() base.RelationalTx
}

type fakeDriverState struct {
	beginCount int
	lastOpts   base.TxnOptions
}

func newFakeDriver(txF func() base.RelationalTx) *fakeDriver {
	d := &fakeDriver{txFactory: txF}
	d.mu.Store(&fakeDriverState{})
	return d
}

func (d *fakeDriver) state() *fakeDriverState {
	return d.mu.Load().(*fakeDriverState)
}

func (d *fakeDriver) BeginTx(_ context.Context, _ core.Connection, opts base.TxnOptions) (base.RelationalTx, error) {
	if d.beginErr != nil {
		return nil, d.beginErr
	}
	old := d.state()
	cp := *old
	cp.beginCount++
	cp.lastOpts = opts
	d.mu.Store(&cp)
	return d.txFactory(), nil
}

type fakeRelConn struct{ id string }

func (c *fakeRelConn) ID() string   { return c.id }
func (c *fakeRelConn) Close() error { return nil }

func TestRelational_Txn_PassesIsolationToDriver(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		iso  base.IsolationLevel
	}{
		{"default", base.IsoDefault},
		{"read_committed", base.IsoReadCommitted},
		{"repeatable_read", base.IsoRepeatableRead},
		{"serializable", base.IsoSerializable},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			tx := &fakeTx{}
			drv := newFakeDriver(func() base.RelationalTx { return tx })
			ra := newRelationalForTest(t, drv)

			err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c1"}, base.TxnOptions{Isolation: c.iso}, func(_ context.Context, _ base.RelationalTx) error {
				return nil
			})
			if err != nil {
				t.Fatalf("RunTxn returned err: %v", err)
			}
			st := drv.state()
			if st.beginCount != 1 {
				t.Errorf("BeginTx called %d times, want 1", st.beginCount)
			}
			if st.lastOpts.Isolation != c.iso {
				t.Errorf("driver received isolation=%v, want %v", st.lastOpts.Isolation, c.iso)
			}
		})
	}
}

func TestRelational_Txn_PassesReadOnlyToDriver(t *testing.T) {
	t.Parallel()
	tx := &fakeTx{}
	drv := newFakeDriver(func() base.RelationalTx { return tx })
	ra := newRelationalForTest(t, drv)

	err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c"}, base.TxnOptions{ReadOnly: true}, func(_ context.Context, _ base.RelationalTx) error {
		return nil
	})
	if err != nil {
		t.Fatalf("RunTxn returned err: %v", err)
	}
	if !drv.state().lastOpts.ReadOnly {
		t.Error("driver did not observe ReadOnly=true")
	}
}

func TestRelational_Txn_CommitsOnNilReturn(t *testing.T) {
	t.Parallel()
	tx := &fakeTx{}
	drv := newFakeDriver(func() base.RelationalTx { return tx })
	ra := newRelationalForTest(t, drv)

	if err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c"}, base.TxnOptions{}, func(_ context.Context, _ base.RelationalTx) error {
		return nil
	}); err != nil {
		t.Fatalf("RunTxn err: %v", err)
	}
	if tx.commits.Load() != 1 {
		t.Errorf("Commit called %d times, want 1", tx.commits.Load())
	}
	if tx.rollbacks.Load() != 0 {
		t.Errorf("Rollback called %d times, want 0", tx.rollbacks.Load())
	}
}

func TestRelational_Txn_RollsBackOnError(t *testing.T) {
	t.Parallel()
	tx := &fakeTx{}
	drv := newFakeDriver(func() base.RelationalTx { return tx })
	ra := newRelationalForTest(t, drv)

	myErr := errors.New("fn business error")
	err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c"}, base.TxnOptions{}, func(_ context.Context, _ base.RelationalTx) error {
		return myErr
	})
	if err == nil {
		t.Fatal("RunTxn returned nil after fn error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if !errors.Is(err, myErr) {
		t.Error("cause not preserved on Unwrap")
	}
	if tx.commits.Load() != 0 {
		t.Errorf("Commit called %d times after fn err, want 0", tx.commits.Load())
	}
	if tx.rollbacks.Load() != 1 {
		t.Errorf("Rollback called %d times after fn err, want 1", tx.rollbacks.Load())
	}
}

func TestRelational_Txn_RollsBackOnPanic(t *testing.T) {
	t.Parallel()
	tx := &fakeTx{}
	drv := newFakeDriver(func() base.RelationalTx { return tx })
	ra := newRelationalForTest(t, drv)

	err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c"}, base.TxnOptions{}, func(_ context.Context, _ base.RelationalTx) error {
		panic("boom")
	})
	if err == nil {
		t.Fatal("RunTxn returned nil after fn panic")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if tx.rollbacks.Load() != 1 {
		t.Errorf("Rollback called %d times after fn panic, want 1", tx.rollbacks.Load())
	}
}

func TestRelational_Txn_BeginTxErrorSurfaces(t *testing.T) {
	t.Parallel()
	drv := newFakeDriver(func() base.RelationalTx { return &fakeTx{} })
	drv.beginErr = errors.New("driver-begin-failed")
	ra := newRelationalForTest(t, drv)

	err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c"}, base.TxnOptions{}, func(_ context.Context, _ base.RelationalTx) error {
		t.Fatal("fn should not run when BeginTx fails")
		return nil
	})
	if err == nil {
		t.Fatal("expected non-nil err on BeginTx failure")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
}

func TestRelational_Txn_CommitErrorSurfaces(t *testing.T) {
	t.Parallel()
	tx := &fakeTx{commitErr: errors.New("commit-failed")}
	drv := newFakeDriver(func() base.RelationalTx { return tx })
	ra := newRelationalForTest(t, drv)
	err := ra.RunTxn(context.Background(), &fakeRelConn{id: "c"}, base.TxnOptions{}, func(_ context.Context, _ base.RelationalTx) error {
		return nil
	})
	if err == nil {
		t.Fatal("Commit error swallowed")
	}
}

func TestRelational_Txn_PreCancelledCtxReturnsTimeout(t *testing.T) {
	t.Parallel()
	drv := newFakeDriver(func() base.RelationalTx { return &fakeTx{} })
	ra := newRelationalForTest(t, drv)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := ra.RunTxn(ctx, &fakeRelConn{id: "c"}, base.TxnOptions{}, func(_ context.Context, _ base.RelationalTx) error {
		t.Fatal("fn should not run on pre-cancelled ctx")
		return nil
	})
	if err == nil {
		t.Fatal("expected err on pre-cancelled ctx")
	}
	if drv.state().beginCount != 0 {
		t.Errorf("BeginTx called %d times on pre-cancelled ctx, want 0", drv.state().beginCount)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("err code %v, want QUERY_TIMEOUT", ce.Code)
	}
}
