package mysql

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type mutateRecordingConn struct {
	mu             sync.Mutex
	id             uint64
	execQueries    []string
	execArgs       [][]any
	rowsAffected   int64
	errExec        error
	blockExecUntil chan struct{}
	execStarted    chan struct{}
}

func (c *mutateRecordingConn) ConnID() uint64 { return c.id }

func (c *mutateRecordingConn) ExecContext(_ context.Context, q string, args ...any) (int64, error) {
	c.mu.Lock()
	c.execQueries = append(c.execQueries, q)
	cp := make([]any, len(args))
	copy(cp, args)
	c.execArgs = append(c.execArgs, cp)
	startedCh := c.execStarted
	blockCh := c.blockExecUntil
	rows := c.rowsAffected
	err := c.errExec
	c.mu.Unlock()

	if startedCh != nil {
		select {
		case <-startedCh:
		default:
			close(startedCh)
		}
	}
	if blockCh != nil {
		<-blockCh
	}
	if err != nil {
		return 0, err
	}
	return rows, nil
}

func (c *mutateRecordingConn) QueryContext(_ context.Context, _ string, _ ...any) (Rows, error) {
	return &fakeRows{}, nil
}

func (c *mutateRecordingConn) PrepareContext(_ context.Context, _ string) error {
	return nil
}

func (c *mutateRecordingConn) BeginTx(_ context.Context, _ TxOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *mutateRecordingConn) Close() error { return nil }

func (c *mutateRecordingConn) recordedQueries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.execQueries))
	copy(out, c.execQueries)
	return out
}

var _ Conn = (*mutateRecordingConn)(nil)

func makeMutateAdapter(t *testing.T, cfg MyConfig, mc *mutateRecordingConn) (*MySQLAdapter, *recordingDriver, *myConnection) {
	t.Helper()
	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: mc.id}}},
	}
	a, err := NewMySQLAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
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
	myc, ok := conn.(*myConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *myConnection", conn)
	}

	myc.driverConn = mc
	return a, drv, myc
}

func baseMutateCfg() MyConfig {
	return MyConfig{
		Host:             "localhost",
		Port:             3306,
		Database:         "testdb",
		StatementTimeout: 30 * time.Second,
	}
}

func simpleInsert(target string) core.Mutation {
	return core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: target,
		Record: map[string]core.FilterValue{
			"id":   core.NewInt64FilterValue(7),
			"name": core.NewStringFilterValue("alice"),
		},
	}
}

func TestMySQL_Mutate_RejectsForeignConnectionTypeWithInternalError(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	m := simpleInsert("users")
	_, err := a.Mutate(context.Background(), &fakeForeignConn{}, m)
	if err == nil {
		t.Fatal("Mutate with foreign conn: expected INTERNAL_ERROR, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Mutate: code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestMySQL_Mutate_RejectsWriteOnReadOnlySource(t *testing.T) {
	t.Parallel()
	cfg := baseMutateCfg()
	cfg.ReadOnly = true

	mc := &mutateRecordingConn{id: 300}
	a, drv, myc := makeMutateAdapter(t, cfg, mc)

	acquiredBeforeMutate := drv.pool.acquireCalls()

	_, err := a.Mutate(context.Background(), myc, simpleInsert("users"))
	if err == nil {
		t.Fatal("Mutate: expected INVALID_QUERY for read-only source, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Mutate: code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "read_only_source" {
		t.Errorf("Mutate: message = %q, want read_only_source", ce.Message)
	}

	if got := drv.pool.acquireCalls(); got != acquiredBeforeMutate {
		t.Errorf("read-only gate leaked through to pool.Acquire: before=%d after=%d", acquiredBeforeMutate, got)
	}
	if execs := mc.recordedQueries(); len(execs) != 0 {
		t.Errorf("read-only gate leaked through to ExecContext: %v", execs)
	}
}

func TestMySQL_Mutate_AllowsInsertOnWritableSource(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{id: 301}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	if _, err := a.Mutate(context.Background(), myc, simpleInsert("users")); err != nil {
		t.Fatalf("Mutate: unexpected error: %v", err)
	}

	queries := mc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no ExecContext calls recorded")
	}
	if !strings.Contains(queries[0], "INSERT INTO") {
		t.Errorf("expected INSERT statement; got SQL: %q", queries[0])
	}
}

func TestMySQL_Mutate_UsesQuestionMarkPlaceholders(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{id: 302}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	if _, err := a.Mutate(context.Background(), myc, simpleInsert("orders")); err != nil {
		t.Fatalf("Mutate: %v", err)
	}

	queries := mc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no ExecContext calls recorded")
	}
	sql := queries[0]
	if !strings.Contains(sql, "?") {
		t.Errorf("expected `?` placeholder in SQL; got: %q", sql)
	}
	if strings.Contains(sql, "$1") || strings.Contains(sql, "$2") {
		t.Errorf("MySQL must NOT emit Postgres-style `$N` placeholders; got: %q", sql)
	}
}

func TestMySQL_Mutate_UsesOnDuplicateKeyForUpsert(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{id: 303}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	upsert := core.Mutation{
		Verb:   core.MutationVerbUpsert,
		Target: "orders",
		Record: map[string]core.FilterValue{
			"id":     core.NewInt64FilterValue(1),
			"status": core.NewStringFilterValue("paid"),
		},
		Conditions: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "id",
			Values: []core.FilterValue{core.NewInt64FilterValue(1)},
		}},
	}

	if _, err := a.Mutate(context.Background(), myc, upsert); err != nil {
		t.Fatalf("Mutate: %v", err)
	}

	queries := mc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no ExecContext calls recorded")
	}
	sql := queries[0]
	if !strings.Contains(sql, "ON DUPLICATE KEY UPDATE") {
		t.Errorf("expected ON DUPLICATE KEY UPDATE; got SQL: %q", sql)
	}
	if !strings.Contains(sql, " AS new ") {
		t.Errorf("expected `AS new` row alias; got SQL: %q", sql)
	}
}

func TestMySQL_Mutate_PropagatesDriverErrorViaErrMap(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{
		id:      304,
		errExec: &fakeNativeMyError{num: 1062},
	}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	_, err := a.Mutate(context.Background(), myc, simpleInsert("users"))
	if err == nil {
		t.Fatal("Mutate: expected driver error to surface, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Mutate: code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMySQL_Mutate_RecordsRowsAffected(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{id: 305, rowsAffected: 42}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	res, err := a.Mutate(context.Background(), myc, simpleInsert("metrics"))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 42 {
		t.Errorf("RowCount = %d, want 42", res.RowCount)
	}
}

func TestMySQL_Mutate_PopulatesResultMetadata(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{id: 306}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	res, err := a.Mutate(context.Background(), myc, simpleInsert("ledger"))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if !strings.HasPrefix(res.ResultID, "mysql-mutate-") {
		t.Errorf("ResultID = %q, want prefix %q", res.ResultID, "mysql-mutate-")
	}
	if res.AdapterID != core.AdapterID("mysql") {
		t.Errorf("AdapterID = %q, want \"mysql\"", res.AdapterID)
	}
	if res.AdapterVersion == "" {
		t.Error("AdapterVersion: empty string")
	}
}

func TestMySQL_Mutate_InstallsWatchCancelForCancellation(t *testing.T) {
	t.Parallel()

	const serverID uint64 = 400
	mc := &mutateRecordingConn{
		id:             serverID,
		blockExecUntil: make(chan struct{}),
		execStarted:    make(chan struct{}),
	}

	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	sideConn := &recordingConn{id: 999}
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: serverID}, sideConn}},
	}
	a, err := NewMySQLAdapter(b, drv, baseMutateCfg())
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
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
	myc := conn.(*myConnection)
	myc.driverConn = mc

	if got, ok := a.lookupServerConnID(myc.id); !ok || got != serverID {
		t.Fatalf("lookupServerConnID(%q) = (%d,%v), want (%d,true)", myc.id, got, ok, serverID)
	}

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.Mutate(ctx, myc, simpleInsert("blocking_table"))
	}()

	select {
	case <-mc.execStarted:
	case <-time.After(2 * time.Second):
		close(mc.blockExecUntil)
		t.Fatal("mutateRecordingConn.ExecContext never started within 2s")
	}

	cancel()

	deadline := time.Now().Add(500 * time.Millisecond)
	saw := false
	for time.Now().Before(deadline) {
		for _, q := range sideConn.recordedQueries() {
			if strings.Contains(q, "KILL QUERY") {
				saw = true
				break
			}
		}
		if saw {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(mc.blockExecUntil)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Mutate goroutine did not return after unblock")
	}

	if !saw {
		t.Errorf("watchdog did not fire KILL QUERY on side connection; recorded: %v", sideConn.recordedQueries())
	}
}

func TestMySQL_Mutate_RejectsBuildErrorViaErrMap(t *testing.T) {
	t.Parallel()
	mc := &mutateRecordingConn{id: 307}
	a, _, myc := makeMutateAdapter(t, baseMutateCfg(), mc)

	bad := core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "users",
		Record: map[string]core.FilterValue{
			"name": core.NewStringFilterValue("bob"),
		},
	}

	_, err := a.Mutate(context.Background(), myc, bad)
	if err == nil {
		t.Fatal("Mutate: expected INVALID_QUERY for update without conditions, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Mutate: code = %v, want INVALID_QUERY", ce.Code)
	}

	if execs := mc.recordedQueries(); len(execs) != 0 {
		t.Errorf("build-error gate leaked through to ExecContext: %v", execs)
	}
}

func TestMySQL_Mutate_AdmissionGateRejectsWhenSaturated(t *testing.T) {
	t.Parallel()
	cfg := baseMutateCfg()
	cfg.MaxInFlight = 1
	rec := &mutateRecordingConn{
		id:             88,
		blockExecUntil: make(chan struct{}),
		execStarted:    make(chan struct{}),
	}
	a, _, mc := makeMutateAdapter(t, cfg, rec)

	m := simpleInsert("users")

	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		_, err := a.Mutate(context.Background(), mc, m)
		done <- result{err: err}
	}()
	<-rec.execStarted
	for a.admission.InFlight() != 1 {
	}

	_, err := a.Mutate(context.Background(), mc, m)
	if err == nil {
		t.Fatal("second Mutate: want RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("second Mutate: want *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("second Mutate: code = %v, want RATE_LIMITED", ce.Code)
	}

	close(rec.blockExecUntil)
	<-done
}

func TestMySQL_Mutate_RecordsPoisonErrorOnDriverFailure(t *testing.T) {
	t.Parallel()
	rec := &mutateRecordingConn{
		id:      99,
		errExec: &fakeMyError{num: 2006},
	}
	a, _, mc := makeMutateAdapter(t, baseMutateCfg(), rec)
	RegisterPoisonHooks(a)

	m := simpleInsert("orders")
	for i := 0; i < 3; i++ {
		if _, err := a.Mutate(context.Background(), mc, m); err == nil {
			t.Fatalf("Mutate #%d: expected error, got nil", i+1)
		}
	}
	if !a.Poison().IsPoisoned(mc.id) {
		t.Errorf("IsPoisoned(%q) = false after 3 connection-class errors; want true", mc.id)
	}
}
