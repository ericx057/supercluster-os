package postgres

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

type multiRowFakeRows struct {
	n       int
	current int
	mu      sync.Mutex
}

func newMultiRowFakeRows(n int) *multiRowFakeRows {
	return &multiRowFakeRows{n: n}
}

func (r *multiRowFakeRows) Next() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.current++
	return r.current <= r.n
}

func (r *multiRowFakeRows) Scan(dest ...any) error { return nil }

func (r *multiRowFakeRows) Values() ([]any, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return []any{r.current}, nil
}

func (r *multiRowFakeRows) Err() error                            { return nil }
func (r *multiRowFakeRows) Close() error                          { return nil }
func (r *multiRowFakeRows) FieldDescriptions() []FieldDescription { return nil }

type cursorScriptableConn struct {
	scriptableConn
	mu           sync.Mutex
	execSQLsAll  []string
	queryRows    map[string]*multiRowFakeRows
	fetchCounter int
}

func newCursorScriptableConn() *cursorScriptableConn {
	return &cursorScriptableConn{
		queryRows: make(map[string]*multiRowFakeRows),
	}
}

func (c *cursorScriptableConn) Exec(ctx context.Context, sql string, args []any) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.execSQLsAll = append(c.execSQLsAll, sql)
	return 1, nil
}

func (c *cursorScriptableConn) Query(ctx context.Context, sql string, args []any) (Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.querySQLs = append(c.querySQLs, sql)

	if strings.Contains(sql, "FETCH FORWARD") || strings.Contains(sql, "FETCH") {
		for name, rows := range c.queryRows {
			if strings.Contains(sql, name) {
				c.fetchCounter++
				return rows, nil
			}
		}

		return &fakeRows{}, nil
	}

	return &fakeRows{}, nil
}

func (c *cursorScriptableConn) sawDeclare() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range append(c.execSQLsAll, c.querySQLs...) {
		if strings.Contains(s, "DECLARE") {
			return true
		}
	}
	return false
}

func (c *cursorScriptableConn) sawFetch() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.querySQLs {
		if strings.Contains(s, "FETCH") {
			return true
		}
	}
	return false
}

func TestPostgres_Stream_UsesCursorAboveThreshold(t *testing.T) {
	t.Parallel()

	const rowCount = 1500

	csConn := newCursorScriptableConn()

	csConn.queryRows["c_"] = newMultiRowFakeRows(rowCount)

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}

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
		connFactory: func() *scriptableConn { return &csConn.scriptableConn },
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := connectAndGet(t, a)
	pc.driverConn = csConn

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "large_table",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	stream, err := a.Stream(context.Background(), pc, q)
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	if stream == nil {
		t.Fatal("Stream: returned nil ResultStream")
	}
	defer stream.Close()

	var consumed int
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for stream.Next(ctx) {
		consumed++
		if consumed >= 10 {
			break
		}
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("Stream.Err: %v", err)
	}

	if !csConn.sawDeclare() {
		t.Errorf("expected DECLARE CURSOR in exec/query calls; exec: %v, query: %v",
			csConn.execSQLsAll, csConn.querySQLs)
	}
	if !csConn.sawFetch() {
		t.Errorf("expected FETCH FORWARD in query calls; got: %v", csConn.querySQLs)
	}
}

func TestPostgres_Stream_BackpressureBlocksOnSlowConsumer(t *testing.T) {
	t.Parallel()

	const totalRows = 50

	slowRows := &countingRows{n: totalRows}

	csConn := newCursorScriptableConn()

	csConn.queryRows["c_"] = newMultiRowFakeRows(totalRows)

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}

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
		connFactory: func() *scriptableConn { return &csConn.scriptableConn },
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := connectAndGet(t, a)

	pc.driverConn = &cursorConnWithRows{
		cursorScriptableConn: csConn,
		rows:                 slowRows,
	}

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "big_table",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := a.Stream(ctx, pc, q)
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	defer stream.Close()

	if !stream.Next(ctx) {
		t.Fatalf("Stream.Next: expected first row, err=%v", stream.Err())
	}

	time.Sleep(50 * time.Millisecond)

	produced := slowRows.nextCalled()
	const bufferCap = 16
	if produced > bufferCap+2 {
		t.Errorf("backpressure violation: producer called Next %d times, want <= %d",
			produced, bufferCap+2)
	}
}

type countingRows struct {
	mu        sync.Mutex
	n         int
	current   int
	nextCount int
}

func (r *countingRows) Next() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextCount++
	r.current++
	return r.current <= r.n
}

func (r *countingRows) Scan(_ ...any) error                   { return nil }
func (r *countingRows) Values() ([]any, error)                { return []any{r.current}, nil }
func (r *countingRows) Err() error                            { return nil }
func (r *countingRows) Close() error                          { return nil }
func (r *countingRows) FieldDescriptions() []FieldDescription { return nil }
func (r *countingRows) nextCalled() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nextCount
}

type cursorConnWithRows struct {
	*cursorScriptableConn
	rows Rows
}

func (c *cursorConnWithRows) Query(ctx context.Context, sql string, args []any) (Rows, error) {
	c.mu.Lock()
	c.querySQLs = append(c.querySQLs, sql)
	c.mu.Unlock()
	if strings.Contains(sql, "FETCH") {
		return c.rows, nil
	}
	return &fakeRows{}, nil
}

type fakeRowsWithFields struct {
	fields   []FieldDescription
	values   []any
	consumed bool
}

func (r *fakeRowsWithFields) Next() bool {
	if r.consumed {
		return false
	}
	r.consumed = true
	return true
}

func (r *fakeRowsWithFields) Scan(_ ...any) error                   { return nil }
func (r *fakeRowsWithFields) Values() ([]any, error)                { return r.values, nil }
func (r *fakeRowsWithFields) Err() error                            { return nil }
func (r *fakeRowsWithFields) Close() error                          { return nil }
func (r *fakeRowsWithFields) FieldDescriptions() []FieldDescription { return r.fields }

type rowReaderConn struct {
	*cursorScriptableConn
	rows     *fakeRowsWithFields
	returned bool
	mu2      sync.Mutex
}

func (c *rowReaderConn) Query(ctx context.Context, sql string, args []any) (Rows, error) {
	c.mu.Lock()
	c.querySQLs = append(c.querySQLs, sql)
	c.mu.Unlock()

	if strings.Contains(sql, "FETCH") {
		c.mu2.Lock()
		defer c.mu2.Unlock()
		if !c.returned {
			c.returned = true
			return c.rows, nil
		}
		return &fakeRows{}, nil
	}
	return &fakeRows{}, nil
}

func TestStream_RowReader_ColumnsAndRow(t *testing.T) {
	t.Parallel()

	namedRows := &fakeRowsWithFields{
		fields: []FieldDescription{
			{Name: "id"},
			{Name: "name"},
		},
		values: []any{int64(7), "ada"},
	}

	csConn := newCursorScriptableConn()
	rc := &rowReaderConn{
		cursorScriptableConn: csConn,
		rows:                 namedRows,
	}

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}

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
		connFactory: func() *scriptableConn { return &csConn.scriptableConn },
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := connectAndGet(t, a)
	pc.driverConn = rc

	stream, err := a.Stream(context.Background(), pc, core.Query{Target: "users"})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	rr, ok := stream.(core.RowReader)
	if !ok {
		t.Fatal("pgResultStream must satisfy core.RowReader")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if !stream.Next(ctx) {
		t.Fatalf("expected one row; Err=%v", stream.Err())
	}
	if cols := rr.Columns(); len(cols) != 2 || cols[0] != "id" || cols[1] != "name" {
		t.Fatalf("Columns() = %v", cols)
	}
	if row := rr.Row(); len(row) != 2 || row[0].(int64) != 7 || row[1].(string) != "ada" {
		t.Fatalf("Row() = %v", row)
	}
}

type unsafeCursorConn struct {
	mu     sync.Mutex
	allSQL []string
}

func (c *unsafeCursorConn) ID() string  { return `unsafe; DROP TABLE users` }
func (c *unsafeCursorConn) PID() uint32 { return 0 }
func (c *unsafeCursorConn) Release()    {}

func (c *unsafeCursorConn) Exec(_ context.Context, sql string, _ []any) (int64, error) {
	c.mu.Lock()
	c.allSQL = append(c.allSQL, sql)
	c.mu.Unlock()
	return 1, nil
}

func (c *unsafeCursorConn) Query(_ context.Context, sql string, _ []any) (Rows, error) {
	c.mu.Lock()
	c.allSQL = append(c.allSQL, sql)
	c.mu.Unlock()
	return &fakeRows{}, nil
}

func (c *unsafeCursorConn) BeginTx(_ context.Context, _ base.TxnOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *unsafeCursorConn) Prepare(_ context.Context, _, _ string) error { return nil }

func (c *unsafeCursorConn) sawDropTable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.allSQL {
		if strings.Contains(s, "DROP TABLE") {
			return true
		}
	}
	return false
}

func TestPostgres_Stream_RejectsUnsafeCursorName(t *testing.T) {
	t.Parallel()

	unsafeConn := &unsafeCursorConn{}

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}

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
		connFactory: func() *scriptableConn { return &scriptableConn{} },
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := connectAndGet(t, a)
	pc.id = `unsafe; DROP TABLE users`
	pc.driverConn = unsafeConn

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "events",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, streamErr := a.Stream(context.Background(), pc, q)

	if unsafeConn.sawDropTable() {
		t.Error("Stream emitted SQL containing DROP TABLE — injection not prevented")
	}

	if streamErr != nil {
		var ce *core.Error
		if !errors.As(streamErr, &ce) {
			t.Errorf("Stream error is not *core.Error: %T %v", streamErr, streamErr)
		}
	}
}
