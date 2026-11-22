package mysql

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type streamingRows struct {
	mu        sync.Mutex
	remaining int
	nextCount int
	scanErr   error
	rowsErr   error
	closeCnt  int
}

func newStreamingRows(n int) *streamingRows {
	return &streamingRows{remaining: n}
}

func (r *streamingRows) Next() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextCount++
	if r.remaining <= 0 {
		return false
	}
	r.remaining--
	return true
}

func (r *streamingRows) Scan(_ ...any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.scanErr
}

func (r *streamingRows) Columns() ([]string, error) {
	return []string{"v"}, nil
}

func (r *streamingRows) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rowsErr
}

func (r *streamingRows) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeCnt++
	return nil
}

func (r *streamingRows) nextCalled() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nextCount
}

func (r *streamingRows) closeCalled() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closeCnt
}

type streamingConn struct {
	mu           sync.Mutex
	id           uint64
	rows         *streamingRows
	errQuery     error
	errPrepare   error
	queryQueries []string
	queryArgs    [][]any
	prepCalls    int
}

func newStreamingConn(rows *streamingRows) *streamingConn {
	return &streamingConn{rows: rows}
}

func (c *streamingConn) ConnID() uint64 { return c.id }

func (c *streamingConn) ExecContext(_ context.Context, _ string, _ ...any) (int64, error) {
	return 0, nil
}

func (c *streamingConn) QueryContext(_ context.Context, q string, args ...any) (Rows, error) {
	c.mu.Lock()
	c.queryQueries = append(c.queryQueries, q)
	cp := make([]any, len(args))
	copy(cp, args)
	c.queryArgs = append(c.queryArgs, cp)
	rows := c.rows
	err := c.errQuery
	c.mu.Unlock()

	if err != nil {
		return nil, err
	}
	if rows == nil {
		return &streamingRows{}, nil
	}
	return rows, nil
}

func (c *streamingConn) PrepareContext(_ context.Context, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prepCalls++
	return c.errPrepare
}

func (c *streamingConn) BeginTx(_ context.Context, _ TxOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *streamingConn) Close() error { return nil }

func (c *streamingConn) recordedQueries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.queryQueries))
	copy(out, c.queryQueries)
	return out
}

var (
	_ Conn = (*streamingConn)(nil)
	_ Rows = (*streamingRows)(nil)
)

func makeStreamAdapter(t *testing.T, cfg MyConfig, sc *streamingConn) (*MySQLAdapter, *myConnection) {
	t.Helper()
	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: sc.id}}},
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
	mc.driverConn = sc
	return a, mc
}

func baseStreamCfg() MyConfig {
	return MyConfig{
		Host:             "localhost",
		Port:             3306,
		Database:         "testdb",
		StatementTimeout: 30 * time.Second,
	}
}

func streamQuery() core.Query {
	return core.Query{
		Operation: core.OperationSelect,
		Target:    "events",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}
}

func TestMySQL_Stream_UsesRowByRow(t *testing.T) {
	t.Parallel()

	const rowCount = 25

	rows := newStreamingRows(rowCount)
	sc := newStreamingConn(rows)
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	stream, err := a.Stream(context.Background(), mc, streamQuery())
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	if stream == nil {
		t.Fatal("Stream: returned nil ResultStream")
	}
	defer stream.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var consumed int
	for stream.Next(ctx) {
		consumed++
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("Stream.Err after EOS: %v", err)
	}
	if consumed != rowCount {
		t.Errorf("consumed rows: want %d, got %d", rowCount, consumed)
	}

	calls := rows.nextCalled()
	if calls < rowCount || calls > rowCount+1 {
		t.Errorf("Rows.Next call count: want in [%d, %d], got %d",
			rowCount, rowCount+1, calls)
	}

	queries := sc.recordedQueries()
	if len(queries) != 1 {
		t.Errorf("QueryContext call count: want 1, got %d (%v)", len(queries), queries)
	}
}

func TestMySQL_Stream_BackpressureBlocksOnSlowConsumer(t *testing.T) {
	t.Parallel()

	const totalRows = 200
	const bufferCap = 16

	rows := newStreamingRows(totalRows)
	sc := newStreamingConn(rows)
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := a.Stream(ctx, mc, streamQuery())
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	defer stream.Close()

	if !stream.Next(ctx) {
		t.Fatalf("Stream.Next: expected first row, err=%v", stream.Err())
	}

	time.Sleep(50 * time.Millisecond)

	produced := rows.nextCalled()

	if produced > bufferCap+4 {
		t.Errorf("backpressure violation: producer drove Rows.Next %d times, want <= %d",
			produced, bufferCap+4)
	}
}

func TestMySQL_Stream_ContextCancellationPropagates(t *testing.T) {
	t.Parallel()

	rows := newStreamingRows(10_000)
	sc := newStreamingConn(rows)
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	streamCtx, streamCancel := context.WithCancel(context.Background())
	stream, err := a.Stream(streamCtx, mc, streamQuery())
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	defer stream.Close()

	if !stream.Next(streamCtx) {
		t.Fatalf("Stream.Next: expected first row, err=%v", stream.Err())
	}
	streamCancel()

	done := make(chan struct{})
	go func() {
		for stream.Next(streamCtx) {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stream.Next did not return false within 2s of ctx cancel")
	}

	termErr := stream.Err()
	if termErr == nil {
		t.Fatal("Stream.Err: want non-nil after ctx cancel, got nil")
	}
	var ce *core.Error
	if !errors.As(termErr, &ce) {
		t.Fatalf("Stream.Err: want *core.Error, got %T %v", termErr, termErr)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("Stream.Err code: want QUERY_TIMEOUT, got %v", ce.Code)
	}
}

func TestMySQL_Stream_RowsCloseCalledOnce(t *testing.T) {
	t.Parallel()

	const rowCount = 5
	rows := newStreamingRows(rowCount)
	sc := newStreamingConn(rows)
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	stream, err := a.Stream(context.Background(), mc, streamQuery())
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for stream.Next(ctx) {
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("Stream.Err: %v", err)
	}

	if cErr := stream.Close(); cErr != nil {
		t.Errorf("Stream.Close after EOS: unexpected error: %v", cErr)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rows.closeCalled() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	got := rows.closeCalled()
	if got != 1 {
		t.Errorf("Rows.Close call count: want exactly 1, got %d", got)
	}
}

func TestMySQL_Stream_AdmissionAcquireRelease(t *testing.T) {
	t.Parallel()

	t.Run("success path releases slot", func(t *testing.T) {
		rows := newStreamingRows(3)
		sc := newStreamingConn(rows)
		a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

		if got := a.admission.InFlight(); got != 0 {
			t.Fatalf("InFlight pre-Stream: want 0, got %d", got)
		}
		stream, err := a.Stream(context.Background(), mc, streamQuery())
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for stream.Next(ctx) {
		}
		if err := stream.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		if got := a.admission.InFlight(); got != 0 {
			t.Errorf("InFlight post-success: want 0, got %d", got)
		}
	})

	t.Run("error path releases slot", func(t *testing.T) {
		sc := newStreamingConn(nil)
		sc.errQuery = errors.New("query boom")
		a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

		if got := a.admission.InFlight(); got != 0 {
			t.Fatalf("InFlight pre-Stream: want 0, got %d", got)
		}
		_, err := a.Stream(context.Background(), mc, streamQuery())
		if err == nil {
			t.Fatal("Stream: want non-nil error, got nil")
		}
		if got := a.admission.InFlight(); got != 0 {
			t.Errorf("InFlight post-error: want 0, got %d", got)
		}
	})

	t.Run("rejects when admission saturated", func(t *testing.T) {
		rows := newStreamingRows(3)
		sc := newStreamingConn(rows)
		cfg := baseStreamCfg()
		cfg.MaxInFlight = 1
		a, mc := makeStreamAdapter(t, cfg, sc)

		if err := a.admission.Acquire(context.Background()); err != nil {
			t.Fatalf("seed Acquire: %v", err)
		}
		defer a.admission.Release()

		_, err := a.Stream(context.Background(), mc, streamQuery())
		if err == nil {
			t.Fatal("Stream: want RATE_LIMITED error, got nil")
		}
		var ce *core.Error
		if !errors.As(err, &ce) {
			t.Fatalf("Stream: want *core.Error, got %T %v", err, err)
		}
		if ce.Code != core.RATE_LIMITED {
			t.Errorf("Stream error code: want RATE_LIMITED, got %v", ce.Code)
		}
	})
}

func TestMySQL_Stream_QueryContextErrorPropagates(t *testing.T) {
	t.Parallel()

	sc := newStreamingConn(nil)
	sc.errQuery = errors.New("connection refused")
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	_, err := a.Stream(context.Background(), mc, streamQuery())
	if err == nil {
		t.Fatal("Stream: want non-nil error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Stream: want *core.Error, got %T %v", err, err)
	}
}

func TestMySQL_Stream_RowLevelErrorSurfaces(t *testing.T) {
	t.Parallel()

	rows := newStreamingRows(2)
	rows.rowsErr = errors.New("row drain failure")
	sc := newStreamingConn(rows)
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	stream, err := a.Stream(context.Background(), mc, streamQuery())
	if err != nil {
		t.Fatalf("Stream: unexpected error: %v", err)
	}
	defer stream.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for stream.Next(ctx) {
	}
	termErr := stream.Err()
	if termErr == nil {
		t.Fatal("Stream.Err: want non-nil with row-level error injected, got nil")
	}
}

func TestMySQL_Stream_CloseIdempotent(t *testing.T) {
	t.Parallel()

	rows := newStreamingRows(3)
	sc := newStreamingConn(rows)
	a, mc := makeStreamAdapter(t, baseStreamCfg(), sc)

	stream, err := a.Stream(context.Background(), mc, streamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if cErr := stream.Close(); cErr != nil {
		t.Errorf("first Close: %v", cErr)
	}
	if cErr := stream.Close(); cErr != nil {
		t.Errorf("second Close: %v", cErr)
	}
}

func TestMySQL_Stream_RejectsForeignConnectionType(t *testing.T) {
	t.Parallel()

	rows := newStreamingRows(0)
	sc := newStreamingConn(rows)
	a, _ := makeStreamAdapter(t, baseStreamCfg(), sc)

	_, err := a.Stream(context.Background(), &foreignStreamConn{}, streamQuery())
	if err == nil {
		t.Fatal("Stream: want non-nil error for foreign Connection type, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Stream: want *core.Error, got %T %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Stream error code: want INTERNAL_ERROR, got %v", ce.Code)
	}
}

type foreignStreamConn struct{ closed atomic.Bool }

func (f *foreignStreamConn) ID() string { return "foreign" }
func (f *foreignStreamConn) Close() error {
	f.closed.Store(true)
	return nil
}
