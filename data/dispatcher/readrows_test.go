package dispatcher

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type countingConnection struct {
	testConnection
	closeCount atomic.Int64
}

func (c *countingConnection) Close() error {
	c.closeCount.Add(1)
	return c.testConnection.Close()
}

func (c *countingConnection) closes() int64 {
	return c.closeCount.Load()
}

type fakeRowStream struct {
	rows    [][]any
	cols    []string
	pos     int
	lastErr error
}

func (s *fakeRowStream) Next(_ context.Context) bool {
	if s.pos >= len(s.rows) {
		return false
	}
	s.pos++
	return true
}

func (s *fakeRowStream) Err() error { return s.lastErr }

func (s *fakeRowStream) Close() error { return nil }

func (s *fakeRowStream) Columns() []string { return s.cols }

func (s *fakeRowStream) Row() []any { return s.rows[s.pos-1] }

type bareStream struct{ done bool }

func (s *bareStream) Next(_ context.Context) bool {
	if s.done {
		return false
	}
	s.done = true
	return true
}
func (s *bareStream) Err() error   { return nil }
func (s *bareStream) Close() error { return nil }

type streamingAdapter struct {
	adapterMixin
	id       core.AdapterID
	version  string
	streamFn func() (core.ResultStream, error)
}

func (a *streamingAdapter) ID() core.AdapterID { return a.id }
func (a *streamingAdapter) Version() string    { return a.version }
func (a *streamingAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		ConsistencyModel:  core.ConsistencyStrong,
		SupportsStreaming: true,
	}
}
func (a *streamingAdapter) Introspect(_ context.Context, _ core.Connection) (core.Schema, error) {
	return core.Schema{AdapterID: a.id, AdapterVersion: a.version}, nil
}
func (a *streamingAdapter) Query(_ context.Context, _ core.Connection, _ core.Query) (core.Result, error) {
	return core.Result{AdapterID: a.id, AdapterVersion: a.version}, nil
}
func (a *streamingAdapter) Mutate(_ context.Context, _ core.Connection, _ core.Mutation) (core.Result, error) {
	return core.Result{AdapterID: a.id, AdapterVersion: a.version}, nil
}
func (a *streamingAdapter) Stream(_ context.Context, _ core.Connection, _ core.Query) (core.ResultStream, error) {
	return a.streamFn()
}

type readRowsOption func(a *streamingAdapter, conn *countingConnection)

func withStreamRows(rows [][]any, cols []string) readRowsOption {
	return func(a *streamingAdapter, _ *countingConnection) {
		a.streamFn = func() (core.ResultStream, error) {
			return &fakeRowStream{rows: rows, cols: cols}, nil
		}
	}
}

func withBareStream() readRowsOption {
	return func(a *streamingAdapter, _ *countingConnection) {
		a.streamFn = func() (core.ResultStream, error) {
			return &bareStream{}, nil
		}
	}
}

func withStreamErr(streamErr error) readRowsOption {
	return func(a *streamingAdapter, _ *countingConnection) {
		a.streamFn = func() (core.ResultStream, error) {
			return nil, streamErr
		}
	}
}

type readRowsHarness struct {
	*testDispatcher
	lastConn *countingConnection
}

func newReadRowsDispatcher(t *testing.T, opts ...readRowsOption) *readRowsHarness {
	t.Helper()
	h := newTestDispatcher(t)

	conn := &countingConnection{
		testConnection: testConnection{tenant: "t1", source: "s1"},
	}

	adapter := &streamingAdapter{
		id:      "stream-adapter",
		version: "s-1",
		streamFn: func() (core.ResultStream, error) {
			return &fakeRowStream{rows: nil, cols: nil}, nil
		},
	}
	for _, opt := range opts {
		opt(adapter, conn)
	}

	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: adapter, Connection: conn})

	return &readRowsHarness{testDispatcher: h, lastConn: conn}
}

func readReq() Request {
	return Request{
		Op:             OpQuery,
		Tenant:         "t1",
		Principal:      "p1",
		SourceID:       "s1",
		IdempotencyKey: "idem-read-1",
		Query: &core.Query{
			Source:    "s1",
			Operation: core.OperationSelect,
			Target:    "tbl",
			Filter: core.FilterDoc{
				Root: core.FilterNode{
					Op:    core.FilterOpExists,
					Field: "id",
				},
			},
		},
	}
}

func TestReadRows_DrainsBoundedRows(t *testing.T) {
	h := newReadRowsDispatcher(t, withStreamRows(
		[][]any{{int64(1), "a"}, {int64(2), "b"}},
		[]string{"id", "v"},
	))
	rows, res, err := h.disp.ReadRows(context.Background(), readReq(), 10)
	if err != nil {
		t.Fatalf("ReadRows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d want 2", len(rows))
	}
	if rows[0].Columns[0] != "id" {
		t.Fatalf("rows[0].Columns[0] = %q want id", rows[0].Columns[0])
	}
	if v, ok := rows[1].Values[1].(string); !ok || v != "b" {
		t.Fatalf("rows[1].Values[1] = %v want b", rows[1].Values[1])
	}
	if res.RowCount != 2 {
		t.Fatalf("res.RowCount = %d want 2", res.RowCount)
	}
	if res.ContentSHA256 == "" {
		t.Fatalf("res.ContentSHA256 is empty")
	}
	if got := len(h.writer.IntentEvents()); got != 1 {
		t.Fatalf("audit intents = %d want 1", got)
	}
	if got := len(h.writer.ResultEvents()); got != 1 {
		t.Fatalf("audit results = %d want 1", got)
	}
	if c := h.lastConn.closes(); c != 1 {
		t.Fatalf("conn closes = %d want 1", c)
	}
}

func TestReadRows_ExceedsMax_FailsClosed(t *testing.T) {
	h := newReadRowsDispatcher(t, withStreamRows(
		[][]any{{1}, {2}, {3}},
		[]string{"id"},
	))
	_, _, err := h.disp.ReadRows(context.Background(), readReq(), 2)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("want RESULT_TOO_LARGE, got %v", err)
	}
}

func TestReadRows_NoRowReader_FeatureDisabled(t *testing.T) {
	h := newReadRowsDispatcher(t, withBareStream())
	_, _, err := h.disp.ReadRows(context.Background(), readReq(), 10)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("want FEATURE_DISABLED, got %v", err)
	}
}

func TestReadRows_StreamError_PropagatesAndClosesConn(t *testing.T) {
	streamErr := core.New(core.PERMISSION_DENIED, "denied")
	h := newReadRowsDispatcher(t, withStreamErr(streamErr))
	_, _, err := h.disp.ReadRows(context.Background(), readReq(), 10)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}
	if c := h.lastConn.closes(); c != 1 {
		t.Fatalf("conn must close on stream error; closes = %d", c)
	}
}

func TestReadRows_RejectsNonQueryOp(t *testing.T) {
	h := newReadRowsDispatcher(t)
	req := readReq()
	req.Op = OpMutate
	_, _, err := h.disp.ReadRows(context.Background(), req, 10)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", err)
	}
}

func TestReadRows_RejectsZeroMaxRows(t *testing.T) {
	h := newReadRowsDispatcher(t)
	_, _, err := h.disp.ReadRows(context.Background(), readReq(), 0)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY for maxRows=0, got %v", err)
	}
}

func TestReadRows_RejectsNegativeMaxRows(t *testing.T) {
	h := newReadRowsDispatcher(t)
	_, _, err := h.disp.ReadRows(context.Background(), readReq(), -1)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY for maxRows=-1, got %v", err)
	}
}

func TestReadRows_EmptyStream(t *testing.T) {
	h := newReadRowsDispatcher(t, withStreamRows([][]any{}, []string{"id"}))
	rows, res, err := h.disp.ReadRows(context.Background(), readReq(), 10)
	if err != nil {
		t.Fatalf("ReadRows on empty stream: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("len(rows) = %d want 0", len(rows))
	}
	if res.RowCount != 0 {
		t.Fatalf("res.RowCount = %d want 0", res.RowCount)
	}
	if res.ContentSHA256 == "" {
		t.Fatalf("res.ContentSHA256 is empty")
	}
}

func TestReadRows_RowValuesAreCopied(t *testing.T) {
	rows := [][]any{{int64(1)}, {int64(2)}}
	h := newReadRowsDispatcher(t, withStreamRows(rows, []string{"n"}))
	got, _, err := h.disp.ReadRows(context.Background(), readReq(), 10)
	if err != nil {
		t.Fatalf("ReadRows: %v", err)
	}
	rows[0][0] = int64(99)
	rows[1][0] = int64(99)
	if got[0].Values[0] != int64(1) || got[1].Values[0] != int64(2) {
		t.Fatalf("row values not copied: got[0]=%v got[1]=%v", got[0].Values[0], got[1].Values[0])
	}
}

func TestReadRows_PreflightDeny(t *testing.T) {
	h := newReadRowsDispatcher(t)
	req := readReq()
	req.Tenant = ""
	_, _, err := h.disp.ReadRows(context.Background(), req, 10)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY on invalid tenant, got %v", err)
	}
	if c := h.lastConn.closes(); c != 0 {
		t.Fatalf("conn closes = %d want 0 (no connection opened)", c)
	}
}
