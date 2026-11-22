package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type recordingTx struct {
	execSQLs   []string
	committed  bool
	rolledBack bool
}

func (t *recordingTx) Commit(_ context.Context) error {
	t.committed = true
	return nil
}

func (t *recordingTx) Rollback(_ context.Context) error {
	t.rolledBack = true
	return nil
}

func (t *recordingTx) Exec(_ context.Context, sql string, _ []any) (int64, error) {
	t.execSQLs = append(t.execSQLs, sql)
	return 0, nil
}

func (t *recordingTx) Query(_ context.Context, _ string, _ []any) (Rows, error) {
	return &fakeRows{}, nil
}

func (t *recordingTx) sawSQL(want string) bool {
	for _, s := range t.execSQLs {
		if s == want {
			return true
		}
	}
	return false
}

func (t *recordingTx) sawSQLContaining(sub string) bool {
	for _, s := range t.execSQLs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

type recordingTxConn struct {
	scriptableConn
	tx *recordingTx
}

func newRecordingTxConn() *recordingTxConn {
	return &recordingTxConn{
		tx: &recordingTx{},
	}
}

func (c *recordingTxConn) BeginTx(_ context.Context, opts base.TxnOptions) (Tx, error) {
	_ = opts
	return c.tx, nil
}

func TestPostgres_Txn_DefaultReadCommitted(t *testing.T) {
	t.Parallel()

	rconn := newRecordingTxConn()

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
	}

	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return &rconn.scriptableConn },
	}
	a, err := makeAdapterWithDriver(t, cfg, drv)
	if err != nil {
		t.Fatalf("makeAdapterWithDriver: %v", err)
	}

	pc := connectAndGet(t, a)

	pc.driverConn = rconn

	var fnCalled bool
	err = a.Transaction(context.Background(), pc, func(ctx context.Context, txConn core.Connection) error {
		fnCalled = true
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: unexpected error: %v", err)
	}
	if !fnCalled {
		t.Fatal("Transaction: user fn was not called")
	}

	if !rconn.tx.sawSQLContaining("READ COMMITTED") {
		t.Errorf("expected SET TRANSACTION ISOLATION LEVEL READ COMMITTED; got exec SQLs: %v", rconn.tx.execSQLs)
	}
}

func TestPostgres_Txn_RollsBackOnError(t *testing.T) {
	t.Parallel()

	rconn := newRecordingTxConn()

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
	}

	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return &rconn.scriptableConn },
	}
	a, err := makeAdapterWithDriver(t, cfg, drv)
	if err != nil {
		t.Fatalf("makeAdapterWithDriver: %v", err)
	}

	pc := connectAndGet(t, a)
	pc.driverConn = rconn

	boom := errors.New("boom")
	err = a.Transaction(context.Background(), pc, func(ctx context.Context, txConn core.Connection) error {
		return boom
	})
	if err == nil {
		t.Fatal("Transaction: expected error, got nil")
	}

	if !rconn.tx.rolledBack {
		t.Error("Transaction: Rollback was not called on error")
	}
	if rconn.tx.committed {
		t.Error("Transaction: Commit was called despite user fn error")
	}
}

func TestPostgres_Txn_ReadOnlyAppliesSetTransaction(t *testing.T) {
	t.Parallel()

	rconn := newRecordingTxConn()

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
		ReadOnly: true,
	}

	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return &rconn.scriptableConn },
	}
	a, err := makeAdapterWithDriver(t, cfg, drv)
	if err != nil {
		t.Fatalf("makeAdapterWithDriver: %v", err)
	}

	pc := connectAndGet(t, a)
	pc.driverConn = rconn

	err = a.Transaction(context.Background(), pc, func(ctx context.Context, txConn core.Connection) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: unexpected error: %v", err)
	}

	if !rconn.tx.sawSQL("SET TRANSACTION READ ONLY") {
		t.Errorf("expected SET TRANSACTION READ ONLY; got exec SQLs: %v", rconn.tx.execSQLs)
	}
}

func makeAdapterWithDriver(t *testing.T, cfg PgConfig, drv Driver) (*PostgresAdapter, error) {
	t.Helper()
	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		return nil, err
	}
	return NewPostgresAdapter(b, drv, cfg)
}
