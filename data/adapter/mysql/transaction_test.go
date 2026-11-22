package mysql

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type txnRecordingConn struct {
	mu            sync.Mutex
	id            uint64
	tx            *recordingTx
	lastBeginOpts TxOptions
	beginErr      error
	errExecOnTx   error
}

func newTxnRecordingConn() *txnRecordingConn {
	return &txnRecordingConn{tx: &recordingTx{}}
}

func (c *txnRecordingConn) ConnID() uint64 { return c.id }

func (c *txnRecordingConn) ExecContext(_ context.Context, _ string, _ ...any) (int64, error) {
	return 0, nil
}

func (c *txnRecordingConn) QueryContext(_ context.Context, _ string, _ ...any) (Rows, error) {
	return &fakeRows{}, nil
}

func (c *txnRecordingConn) PrepareContext(_ context.Context, _ string) error { return nil }

func (c *txnRecordingConn) BeginTx(_ context.Context, opts TxOptions) (Tx, error) {
	c.mu.Lock()
	c.lastBeginOpts = opts
	if c.errExecOnTx != nil {
		c.tx.errExec = c.errExecOnTx
	}
	tx := c.tx
	err := c.beginErr
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return tx, nil
}

func (c *txnRecordingConn) Close() error { return nil }

func (c *txnRecordingConn) capturedOpts() TxOptions {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastBeginOpts
}

var _ Conn = (*txnRecordingConn)(nil)

type commitErrTx struct {
	recordingTx
	commitErr error
}

func (t *commitErrTx) Commit() error {
	t.mu.Lock()
	t.commitCalls++
	t.mu.Unlock()
	return t.commitErr
}

var _ Tx = (*commitErrTx)(nil)

type commitErrConn struct {
	txnRecordingConn
	commitTx *commitErrTx
}

func (c *commitErrConn) BeginTx(_ context.Context, opts TxOptions) (Tx, error) {
	c.mu.Lock()
	c.lastBeginOpts = opts
	tx := c.commitTx
	c.mu.Unlock()
	return tx, nil
}

var _ Conn = (*commitErrConn)(nil)

func makeTxnAdapter(t *testing.T, cfg MyConfig, conn Conn, connID uint64) (*MySQLAdapter, *myConnection) {
	t.Helper()
	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: connID}}},
	}
	a, err := NewMySQLAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}
	c, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "mysql",
		Options: map[string]string{
			"host":     "localhost",
			"port":     "3306",
			"database": "testdb",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	mc, ok := c.(*myConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *myConnection", c)
	}
	mc.driverConn = conn
	return a, mc
}

func baseTxnCfg() MyConfig {
	return MyConfig{
		Host:             "localhost",
		Port:             3306,
		Database:         "testdb",
		StatementTimeout: 30 * time.Second,
	}
}

func txContainsSQL(t *recordingTx, want string) bool {
	for _, q := range t.recordedQueries() {
		if strings.Contains(q, want) {
			return true
		}
	}
	return false
}

func txHasExactSQL(t *recordingTx, want string) bool {
	for _, q := range t.recordedQueries() {
		if q == want {
			return true
		}
	}
	return false
}

func TestMySQL_Txn_DefaultRepeatableRead(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 1)

	var fnCalled bool
	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		fnCalled = true
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: unexpected error: %v", err)
	}
	if !fnCalled {
		t.Fatal("Transaction: user fn was not called")
	}

	if !txContainsSQL(conn.tx, "REPEATABLE READ") {
		t.Errorf("expected SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; got exec SQLs: %v", conn.tx.recordedQueries())
	}

	if conn.tx.commitCalls != 1 {
		t.Errorf("commit calls: want 1, got %d", conn.tx.commitCalls)
	}

	if got := conn.capturedOpts().Isolation; got != IsoRepeatableRead {
		t.Errorf("BeginTx Isolation = %v, want IsoRepeatableRead", got)
	}
	if conn.capturedOpts().ReadOnly {
		t.Error("BeginTx ReadOnly: want false on a writable adapter")
	}
}

func TestMySQL_Txn_RollsBackOnError(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 2)

	boom := errors.New("boom")
	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		return boom
	})
	if err == nil {
		t.Fatal("Transaction: expected error, got nil")
	}

	if conn.tx.rollbackCnt != 1 {
		t.Errorf("rollback count: want 1, got %d", conn.tx.rollbackCnt)
	}
	if conn.tx.commitCalls != 0 {
		t.Errorf("commit count: want 0 (rolled-back txn), got %d", conn.tx.commitCalls)
	}
}

func TestMySQL_Txn_ReadOnlyAppliesSetTransaction(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	cfg := baseTxnCfg()
	cfg.ReadOnly = true
	a, mc := makeTxnAdapter(t, cfg, conn, 3)

	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: unexpected error: %v", err)
	}

	if !txHasExactSQL(conn.tx, "SET TRANSACTION READ ONLY") {
		t.Errorf("expected SET TRANSACTION READ ONLY in tx execs; got: %v", conn.tx.recordedQueries())
	}

	if !conn.capturedOpts().ReadOnly {
		t.Error("BeginTx ReadOnly: want true when adapter cfg.ReadOnly=true")
	}
}

func TestMySQL_Txn_AdmissionAcquireRelease(t *testing.T) {
	t.Parallel()

	t.Run("success path releases slot", func(t *testing.T) {
		conn := newTxnRecordingConn()
		a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 4)
		if got := a.admission.InFlight(); got != 0 {
			t.Fatalf("InFlight pre-Transaction: want 0, got %d", got)
		}
		err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
			return nil
		})
		if err != nil {
			t.Fatalf("Transaction: %v", err)
		}
		if got := a.admission.InFlight(); got != 0 {
			t.Errorf("InFlight post-success: want 0, got %d", got)
		}
	})

	t.Run("error path releases slot", func(t *testing.T) {
		conn := newTxnRecordingConn()
		a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 5)
		_ = a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
			return errors.New("fn err")
		})
		if got := a.admission.InFlight(); got != 0 {
			t.Errorf("InFlight post-error: want 0, got %d", got)
		}
	})

	t.Run("rejects when admission saturated", func(t *testing.T) {
		conn := newTxnRecordingConn()
		cfg := baseTxnCfg()
		cfg.MaxInFlight = 1
		a, mc := makeTxnAdapter(t, cfg, conn, 6)

		if err := a.admission.Acquire(context.Background()); err != nil {
			t.Fatalf("seed Acquire: %v", err)
		}
		defer a.admission.Release()

		err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
			return nil
		})
		if err == nil {
			t.Fatal("Transaction: want RATE_LIMITED, got nil")
		}
		var ce *core.Error
		if !errors.As(err, &ce) {
			t.Fatalf("Transaction: want *core.Error, got %T %v", err, err)
		}
		if ce.Code != core.RATE_LIMITED {
			t.Errorf("Transaction error code: want RATE_LIMITED, got %v", ce.Code)
		}

		if got := conn.capturedOpts().Isolation; got != IsoUnspecified {
			t.Errorf("BeginTx should not have run; captured isolation = %v", got)
		}
	})
}

func TestMySQL_Txn_IsolationOverride_Serializable(t *testing.T) {
	t.Parallel()

	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	conn := newTxnRecordingConn()
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: 7}}},
	}
	cfg := baseTxnCfg()
	a, err := NewMySQLAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}

	a.RelationalAdapter = base.NewRelationalAdapter(
		b,
		relDriver{drv: drv},
		base.WithDefaultIsolation(base.IsoSerializable),
	)
	c, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "mysql",
		Options: map[string]string{
			"host":     "localhost",
			"port":     "3306",
			"database": "testdb",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	mc, ok := c.(*myConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *myConnection", c)
	}
	mc.driverConn = conn

	if err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		return nil
	}); err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if !txContainsSQL(conn.tx, "SERIALIZABLE") {
		t.Errorf("expected SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; got %v", conn.tx.recordedQueries())
	}
}

func TestMySQL_Txn_UserFnPanicCausesRollback(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 8)

	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Transaction must absorb the panic; got: %v", r)
		}
	}()
	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		panic("user fn boom")
	})
	if err == nil {
		t.Fatal("Transaction: want non-nil error after fn panic, got nil")
	}
	if conn.tx.rollbackCnt != 1 {
		t.Errorf("rollback after panic: want 1, got %d", conn.tx.rollbackCnt)
	}
	if conn.tx.commitCalls != 0 {
		t.Errorf("commit after panic: want 0, got %d", conn.tx.commitCalls)
	}

	if got := a.admission.InFlight(); got != 0 {
		t.Errorf("InFlight after panic: want 0, got %d", got)
	}
}

func TestMySQL_Txn_CommitErrorSurfaces(t *testing.T) {
	t.Parallel()

	ctx := &commitErrConn{
		txnRecordingConn: txnRecordingConn{tx: &recordingTx{}},
		commitTx: &commitErrTx{
			commitErr: errors.New("commit denied"),
		},
	}
	a, mc := makeTxnAdapter(t, baseTxnCfg(), ctx, 9)

	err := a.Transaction(context.Background(), mc, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	if err == nil {
		t.Fatal("Transaction: want non-nil error from Commit failure, got nil")
	}
}

func TestMySQL_Txn_CtxCancellationHonoured(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	a, mc := makeTxnAdapter(t, baseTxnCfg(), conn, 10)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := a.Transaction(ctx, mc, func(_ context.Context, _ core.Connection) error {
		t.Fatal("user fn must not run on a pre-cancelled ctx")
		return nil
	})
	if err == nil {
		t.Fatal("Transaction: want non-nil error on cancelled ctx, got nil")
	}

	if got := a.admission.InFlight(); got != 0 {
		t.Errorf("InFlight after cancel: want 0, got %d", got)
	}
}

func TestMySQL_Txn_RejectsForeignConnectionType(t *testing.T) {
	t.Parallel()

	conn := newTxnRecordingConn()
	a, _ := makeTxnAdapter(t, baseTxnCfg(), conn, 11)

	err := a.Transaction(context.Background(), &fakeForeignConn{}, func(_ context.Context, _ core.Connection) error {
		t.Fatal("user fn must not run on foreign conn type")
		return nil
	})
	if err == nil {
		t.Fatal("Transaction with foreign conn: expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Transaction: want *core.Error, got %T %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Transaction error code: want INTERNAL_ERROR, got %v", ce.Code)
	}
}
