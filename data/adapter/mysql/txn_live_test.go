//go:build integration

package mysql

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func liveMyConn(t *testing.T) *myConnection {
	t.Helper()
	port, err := strconv.Atoi(os.Getenv("MYSQL_LIVE_PORT"))
	if err != nil {
		t.Skip("MYSQL_LIVE_PORT not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := MyConfig{
		Host: "127.0.0.1", Port: uint16(port), User: "root", Password: os.Getenv("MYSQL_LIVE_PASSWORD"),
		Database: "d", PoolSize: 2, StatementTimeout: 5 * time.Second,
	}
	drv, err := NewMySQLDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("driver: %v", err)
	}
	pool, err := drv.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close(context.Background()) })
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &myConnection{id: "live", driverConn: conn}
}

func countRows(t *testing.T, mc *myConnection, table string) int {
	t.Helper()
	rows, err := mc.driverConn.QueryContext(context.Background(), "SELECT COUNT(*) FROM "+table)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var n int
	if !rows.Next() || rows.Scan(&n) != nil {
		t.Fatal("count scan failed")
	}
	return n
}

func TestLiveMySQLTxnClosureWritesRollBack(t *testing.T) {
	mc := liveMyConn(t)
	ctx := context.Background()
	if _, err := mc.driverConn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS txn_probe (id INT PRIMARY KEY) ENGINE=InnoDB"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := mc.driverConn.ExecContext(ctx, "DELETE FROM txn_probe"); err != nil {
		t.Fatalf("reset: %v", err)
	}

	b := makeBaseAdapter(t)
	for _, iso := range []base.IsolationLevel{base.IsoDefault, base.IsoReadCommitted, base.IsoSerializable} {
		r := base.NewRelationalAdapter(b, relDriver{}, base.WithDefaultIsolation(base.IsoRepeatableRead))
		boom := errors.New("boom")
		err := r.RunTxn(ctx, mc, base.TxnOptions{Isolation: iso}, func(ctx context.Context, _ base.RelationalTx) error {
			if _, err := mc.driverConn.ExecContext(ctx, "INSERT INTO txn_probe VALUES (1)"); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("iso %v: want the closure's own error, got %v", iso, err)
		}
		if n := countRows(t, mc, "txn_probe"); n != 0 {
			t.Fatalf("iso %v: closure write survived rollback (%d rows): closure ran outside the transaction", iso, n)
		}
	}
}

func TestLiveMySQLTxnClosureWritesCommit(t *testing.T) {
	mc := liveMyConn(t)
	ctx := context.Background()
	if _, err := mc.driverConn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS txn_commit_probe (id INT PRIMARY KEY) ENGINE=InnoDB"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := mc.driverConn.ExecContext(ctx, "DELETE FROM txn_commit_probe"); err != nil {
		t.Fatalf("reset: %v", err)
	}
	r := base.NewRelationalAdapter(makeBaseAdapter(t), relDriver{}, base.WithDefaultIsolation(base.IsoRepeatableRead))
	err := r.RunTxn(ctx, mc, base.TxnOptions{}, func(ctx context.Context, _ base.RelationalTx) error {
		_, err := mc.driverConn.ExecContext(ctx, "INSERT INTO txn_commit_probe VALUES (1)")
		return err
	})
	if err != nil {
		t.Fatalf("commit path: %v", err)
	}
	if n := countRows(t, mc, "txn_commit_probe"); n != 1 {
		t.Fatalf("committed rows = %d, want 1", n)
	}
}
