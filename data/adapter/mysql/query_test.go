package mysql

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type programmableConn struct {
	mu              sync.Mutex
	id              uint64
	queryQueries    []string
	queryArgs       [][]any
	prepared        []string
	errQuery        error
	errPrepare      error
	rowsToReturn    int
	blockQueryUntil chan struct{}
	queryStarted    chan struct{}
}

func (c *programmableConn) ConnID() uint64 { return c.id }

func (c *programmableConn) ExecContext(_ context.Context, _ string, _ ...any) (int64, error) {
	return 0, nil
}

func (c *programmableConn) QueryContext(_ context.Context, q string, args ...any) (Rows, error) {
	c.mu.Lock()
	c.queryQueries = append(c.queryQueries, q)
	cp := make([]any, len(args))
	copy(cp, args)
	c.queryArgs = append(c.queryArgs, cp)
	startedCh := c.queryStarted
	blockCh := c.blockQueryUntil
	rows := c.rowsToReturn
	err := c.errQuery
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
		return nil, err
	}
	return &programmableRows{remaining: rows}, nil
}

func (c *programmableConn) PrepareContext(_ context.Context, q string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.errPrepare != nil {
		return c.errPrepare
	}
	c.prepared = append(c.prepared, q)
	return nil
}

func (c *programmableConn) BeginTx(_ context.Context, _ TxOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *programmableConn) Close() error { return nil }

func (c *programmableConn) recordedQueries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.queryQueries))
	copy(out, c.queryQueries)
	return out
}

func (c *programmableConn) prepareCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.prepared)
}

type programmableRows struct {
	remaining int
	closed    atomic.Bool
	err       error
}

func (r *programmableRows) Next() bool {
	if r.remaining <= 0 {
		return false
	}
	r.remaining--
	return true
}
func (r *programmableRows) Scan(_ ...any) error        { return nil }
func (r *programmableRows) Columns() ([]string, error) { return nil, nil }
func (r *programmableRows) Err() error                 { return r.err }
func (r *programmableRows) Close() error {
	r.closed.Store(true)
	return nil
}

var (
	_ Conn = (*programmableConn)(nil)
	_ Rows = (*programmableRows)(nil)
)

func makeQueryAdapter(t *testing.T, cfg MyConfig, pc *programmableConn) (*MySQLAdapter, *recordingDriver, *myConnection) {
	t.Helper()
	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: pc.id}}},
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
	mc, ok := conn.(*myConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *myConnection", conn)
	}

	mc.driverConn = pc
	return a, drv, mc
}

func baseQueryCfg() MyConfig {
	return MyConfig{
		Host:             "localhost",
		Port:             3306,
		Database:         "testdb",
		StatementTimeout: 30 * time.Second,
	}
}

func simpleSelectQuery(target string) core.Query {
	return core.Query{
		Operation: core.OperationSelect,
		Target:    target,
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "id",
			Values: []core.FilterValue{{}},
		}},
		Consistency: core.ConsistencyStrong,
	}
}

func TestMySQL_Query_RejectsForeignConnectionTypeWithInternalError(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	q := simpleSelectQuery("users")
	_, err := a.Query(context.Background(), &fakeForeignConn{}, q)
	if err == nil {
		t.Fatal("Query with foreign conn: expected INTERNAL_ERROR, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Query: code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestMySQL_Query_InjectsMaxExecutionTimeHint(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{id: 100}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)
	q := simpleSelectQuery("users")

	if _, err := a.Query(context.Background(), mc, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}

	queries := pc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no QueryContext calls recorded")
	}
	if !strings.Contains(queries[0], "/*+ MAX_EXECUTION_TIME(") {
		t.Errorf("expected MAX_EXECUTION_TIME hint; got SQL: %q", queries[0])
	}
}

func TestMySQL_Query_HintUsesConfiguredStatementTimeout(t *testing.T) {
	t.Parallel()
	cfg := baseQueryCfg()
	cfg.StatementTimeout = 5 * time.Second
	pc := &programmableConn{id: 101}
	a, _, mc := makeQueryAdapter(t, cfg, pc)

	if _, err := a.Query(context.Background(), mc, simpleSelectQuery("users")); err != nil {
		t.Fatalf("Query: %v", err)
	}

	queries := pc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no QueryContext calls recorded")
	}
	if !strings.Contains(queries[0], "/*+ MAX_EXECUTION_TIME(5000) */") {
		t.Errorf("expected MAX_EXECUTION_TIME(5000); got SQL: %q", queries[0])
	}
}

func TestMySQL_Query_HintDefaultsTo30000WhenStatementTimeoutZero(t *testing.T) {
	t.Parallel()
	cfg := baseQueryCfg()
	cfg.StatementTimeout = 0
	pc := &programmableConn{id: 102}
	a, _, mc := makeQueryAdapter(t, cfg, pc)

	if _, err := a.Query(context.Background(), mc, simpleSelectQuery("users")); err != nil {
		t.Fatalf("Query: %v", err)
	}

	queries := pc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no QueryContext calls recorded")
	}
	if !strings.Contains(queries[0], "/*+ MAX_EXECUTION_TIME(30000) */") {
		t.Errorf("expected MAX_EXECUTION_TIME(30000); got SQL: %q", queries[0])
	}
}

func TestMySQL_Query_UsesQuestionMarkPlaceholders(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{id: 103}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)

	if _, err := a.Query(context.Background(), mc, simpleSelectQuery("orders")); err != nil {
		t.Fatalf("Query: %v", err)
	}

	queries := pc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no QueryContext calls recorded")
	}
	sql := queries[0]
	if !strings.Contains(sql, "?") {
		t.Errorf("expected `?` placeholder in SQL; got: %q", sql)
	}
	if strings.Contains(sql, "$1") || strings.Contains(sql, "$2") {
		t.Errorf("MySQL must NOT emit Postgres-style `$N` placeholders; got: %q", sql)
	}
}

func TestMySQL_Query_PreparesAndCachesStatement(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{id: 104}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)
	q := simpleSelectQuery("audit")

	if _, err := a.Query(context.Background(), mc, q); err != nil {
		t.Fatalf("Query #1: %v", err)
	}
	first := pc.prepareCount()

	if _, err := a.Query(context.Background(), mc, q); err != nil {
		t.Fatalf("Query #2: %v", err)
	}
	second := pc.prepareCount()

	if first != 1 {
		t.Errorf("expected 1 PrepareContext after first Query; got %d", first)
	}
	if second != 1 {
		t.Errorf("expected still 1 PrepareContext after second Query (cache hit); got %d", second)
	}
}

type fakeNativeMyError struct{ num uint16 }

func (e *fakeNativeMyError) Error() string         { return "mysql_native_error" }
func (e *fakeNativeMyError) MyErrorNumber() uint16 { return e.num }

func TestMySQL_Query_PropagatesDriverErrorViaErrMap(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{
		id:       105,
		errQuery: &fakeNativeMyError{num: 1146},
	}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)

	_, err := a.Query(context.Background(), mc, simpleSelectQuery("ghost_table"))
	if err == nil {
		t.Fatal("Query: expected driver error to surface, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}

	if ce.Code != core.SCHEMA_OBJECT_GONE {
		t.Errorf("Query: code = %v, want SCHEMA_OBJECT_GONE", ce.Code)
	}
}

func TestMySQL_Query_TruncatesAtStreamThreshold(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{id: 106, rowsToReturn: 1500}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)

	res, err := a.Query(context.Background(), mc, simpleSelectQuery("events"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if !res.Truncated {
		t.Error("expected Truncated=true above StreamThreshold(1000)")
	}

	if res.RowCount != 1000 {
		t.Errorf("expected RowCount=1000 at truncation; got %d", res.RowCount)
	}
}

func TestMySQL_Query_RecordsRowCount(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{id: 107, rowsToReturn: 7}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)

	res, err := a.Query(context.Background(), mc, simpleSelectQuery("metrics"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.Truncated {
		t.Error("expected Truncated=false below StreamThreshold")
	}
	if res.RowCount != 7 {
		t.Errorf("expected RowCount=7; got %d", res.RowCount)
	}
}

func TestMySQL_Query_PopulatesResultMetadata(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{id: 108}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)
	q := simpleSelectQuery("ledger")
	q.Consistency = core.ConsistencyStrong

	res, err := a.Query(context.Background(), mc, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if !strings.HasPrefix(res.ResultID, "mysql-result-") {
		t.Errorf("ResultID = %q, want prefix %q", res.ResultID, "mysql-result-")
	}
	if res.AdapterID != core.AdapterID("mysql") {
		t.Errorf("AdapterID = %q, want \"mysql\"", res.AdapterID)
	}
	if res.Consistency != core.ConsistencyStrong {
		t.Errorf("Consistency = %v, want ConsistencyStrong", res.Consistency)
	}
	if res.AdapterVersion == "" {
		t.Error("AdapterVersion: empty string")
	}
}

func TestMySQL_Query_InstallsWatchCancelForCancellation(t *testing.T) {
	t.Parallel()

	const serverID uint64 = 200
	pc := &programmableConn{
		id:              serverID,
		blockQueryUntil: make(chan struct{}),
		queryStarted:    make(chan struct{}),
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
	a, err := NewMySQLAdapter(b, drv, baseQueryCfg())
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
	mc := conn.(*myConnection)
	mc.driverConn = pc

	if got, ok := a.lookupServerConnID(mc.id); !ok || got != serverID {
		t.Fatalf("lookupServerConnID(%q) = (%d,%v), want (%d,true)", mc.id, got, ok, serverID)
	}

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.Query(ctx, mc, simpleSelectQuery("blocking_table"))
	}()

	select {
	case <-pc.queryStarted:
	case <-time.After(2 * time.Second):
		close(pc.blockQueryUntil)
		t.Fatal("programmableConn.QueryContext never started within 2s")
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

	close(pc.blockQueryUntil)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Query goroutine did not return after unblock")
	}

	if !saw {
		t.Errorf("watchdog did not fire KILL QUERY on side connection; recorded: %v", sideConn.recordedQueries())
	}
}

func TestMySQL_InjectMaxExecutionTime_HandlesNonSelectSQL(t *testing.T) {
	t.Parallel()
	in := "INSERT INTO `users` (`id`) VALUES (?)"
	out := injectMaxExecutionTime(in, 30000)
	if out != in {
		t.Errorf("non-SELECT SQL must be unchanged; got %q want %q", out, in)
	}
}

func TestMySQL_InjectMaxExecutionTime_CaseInsensitiveSelectMatch(t *testing.T) {
	t.Parallel()
	cases := []string{
		"select * from t",
		"  SELECT * FROM t",
		"Select * From t",
	}
	for _, in := range cases {
		out := injectMaxExecutionTime(in, 5000)
		if !strings.Contains(out, "/*+ MAX_EXECUTION_TIME(5000) */") {
			t.Errorf("input %q: missing hint; got %q", in, out)
		}
	}
}

func TestMySQL_InjectMaxExecutionTime_RejectsSelectXWithoutWordBoundary(t *testing.T) {
	t.Parallel()
	cases := []string{
		"SELECTX FROM t",
		"SELECT_count FROM t",
		"SELECT9 FROM t",
	}
	for _, in := range cases {
		in := in
		t.Run(in, func(t *testing.T) {
			t.Parallel()
			out := injectMaxExecutionTime(in, 30000)
			if out != in {
				t.Errorf("non-keyword SELECT-prefixed identifier must be unchanged; got %q want %q", out, in)
			}
		})
	}
}

func TestMySQL_InjectMaxExecutionTime_AcceptsSelectFollowedByOpenParen(t *testing.T) {
	t.Parallel()
	in := "SELECT(1)"
	out := injectMaxExecutionTime(in, 5000)
	if !strings.Contains(out, "/*+ MAX_EXECUTION_TIME(5000) */") {
		t.Errorf("SELECT followed by `(` must receive the hint; got %q", out)
	}

	wantPrefix := "SELECT /*+ MAX_EXECUTION_TIME(5000) */(1)"
	if out != wantPrefix {
		t.Errorf("hint placement: got %q, want %q", out, wantPrefix)
	}
}

func TestMySQL_Query_AdmissionGateRejectsWhenSaturated(t *testing.T) {
	t.Parallel()
	cfg := baseQueryCfg()
	cfg.MaxInFlight = 1
	pc := &programmableConn{
		id:              42,
		blockQueryUntil: make(chan struct{}),
		queryStarted:    make(chan struct{}),
	}
	a, _, mc := makeQueryAdapter(t, cfg, pc)

	q := simpleSelectQuery("users")

	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		_, err := a.Query(context.Background(), mc, q)
		done <- result{err: err}
	}()

	<-pc.queryStarted

	for a.admission.InFlight() != 1 {
	}

	_, err := a.Query(context.Background(), mc, q)
	if err == nil {
		t.Fatal("second Query: want RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("second Query: want *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("second Query: code = %v, want RATE_LIMITED", ce.Code)
	}

	close(pc.blockQueryUntil)
	<-done
}

func TestMySQL_Query_RecordsPoisonErrorOnDriverFailure(t *testing.T) {
	t.Parallel()
	pc := &programmableConn{
		id:       77,
		errQuery: &fakeMyError{num: 2006},
	}
	a, _, mc := makeQueryAdapter(t, baseQueryCfg(), pc)
	RegisterPoisonHooks(a)

	q := simpleSelectQuery("events")

	for i := 0; i < 3; i++ {
		if _, err := a.Query(context.Background(), mc, q); err == nil {
			t.Fatalf("Query #%d: expected error, got nil", i+1)
		}
	}
	if !a.Poison().IsPoisoned(mc.id) {
		t.Errorf("IsPoisoned(%q) = false after 3 connection-class errors; want true", mc.id)
	}
}
