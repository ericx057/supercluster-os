package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func makeAdapterWithScriptable(t *testing.T, cfg PgConfig) (*PostgresAdapter, *scriptableDriver) {
	t.Helper()
	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &scriptableDriver{}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}
	return a, drv
}

func connectAndGet(t *testing.T, a *PostgresAdapter) *pgConnection {
	t.Helper()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "test",
		SourceID:  "src",
		AdapterID: "postgres",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	pc, ok := conn.(*pgConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *pgConnection", conn)
	}
	return pc
}

func TestPostgres_Query_SetsStatementTimeout(t *testing.T) {
	t.Parallel()

	const timeoutDur = 30 * time.Second
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: timeoutDur,
	}
	a, drv := makeAdapterWithScriptable(t, cfg)
	pc := connectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "users",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), pc, q)
	if err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}

	wantSQL := fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", timeoutDur.Milliseconds())
	if !sc.sawExecSQL(wantSQL) {
		t.Errorf("expected Exec with %q; got execs: %v", wantSQL, sc.execSQLs)
	}
}

func TestPostgres_Query_UsesPreparedStatement(t *testing.T) {
	t.Parallel()

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	a, drv := makeAdapterWithScriptable(t, cfg)
	pc := connectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "orders",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), pc, q); err != nil {
		t.Fatalf("Query (1st): %v", err)
	}
	sc := drv.lastConn()
	firstPrepCount := sc.prepareCount()

	if _, err := a.Query(context.Background(), pc, q); err != nil {
		t.Fatalf("Query (2nd): %v", err)
	}
	secondPrepCount := sc.prepareCount()

	if firstPrepCount != 1 {
		t.Errorf("expected 1 Prepare after first Query, got %d", firstPrepCount)
	}
	if secondPrepCount != 1 {
		t.Errorf("expected still 1 Prepare after second Query (cache hit), got %d", secondPrepCount)
	}
}

type blockingConn struct {
	scriptableConn
	queryStarted chan struct{}
	unblock      chan struct{}
}

func newBlockingConn(pid uint32) *blockingConn {
	return &blockingConn{
		scriptableConn: scriptableConn{pid: pid},
		queryStarted:   make(chan struct{}),
		unblock:        make(chan struct{}),
	}
}

func (c *blockingConn) Query(_ context.Context, sql string, _ []any) (Rows, error) {
	c.mu.Lock()
	c.querySQLs = append(c.querySQLs, sql)
	c.mu.Unlock()

	select {
	case <-c.queryStarted:
	default:
		close(c.queryStarted)
	}
	<-c.unblock
	return &fakeRows{}, nil
}

func TestPostgres_Query_WatchdogFiresOnCtxCancel(t *testing.T) {
	t.Parallel()

	const testPID = uint32(42000)

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}

	bc := newBlockingConn(testPID)

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &scriptableDriver{
		connFactory: func() *scriptableConn {
			return &bc.scriptableConn
		},
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := connectAndGet(t, a)

	pc.driverConn = bc

	a.pidByConnID.Store(pc.id, testPID)

	ctx, cancel := context.WithCancel(context.Background())

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "events",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.Query(ctx, pc, q)
	}()

	select {
	case <-bc.queryStarted:
	case <-time.After(2 * time.Second):
		close(bc.unblock)
		t.Fatal("blockingConn.Query never started within 2s")
	}

	cancel()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if drv.wasCancelledWith(testPID) {
			close(bc.unblock)
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("query goroutine did not complete after unblock")
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(bc.unblock)
	select {
	case <-done:
	case <-time.After(time.Second):
	}
	t.Errorf("watchdog did not call Driver.Cancel with pid=%d", testPID)
}

func TestPostgres_Query_RejectsForeignConnectionType(t *testing.T) {
	t.Parallel()

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
	}
	a, _ := makeAdapterWithScriptable(t, cfg)

	foreignConn := &fakeConnection{id: "wrong-type"}

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "t",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), foreignConn, q)
	if err == nil {
		t.Fatal("Query: expected INTERNAL_ERROR for wrong connection type, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Query: code = %v, want INTERNAL_ERROR", ce.Code)
	}
}
