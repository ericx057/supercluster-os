package base_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type scriptedFetcher struct {
	mu     sync.Mutex
	calls  []string
	chunks []base.Chunk
	errs   []error
	idx    int
}

func (f *scriptedFetcher) Fetch(_ context.Context, _ base.JobHandle, cursor string) (base.Chunk, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, cursor)
	if f.idx >= len(f.chunks) {
		return base.Chunk{Done: true}, nil
	}
	c := f.chunks[f.idx]
	var e error
	if f.idx < len(f.errs) {
		e = f.errs[f.idx]
	}
	f.idx++
	return c, e
}

func (f *scriptedFetcher) callsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.calls))
	copy(out, f.calls)
	return out
}

func row(vals ...any) core.Row {
	return core.Row{Values: vals}
}

func drainAll(t *testing.T, c *base.ChunkResult) ([]core.Row, error) {
	t.Helper()
	ctx := context.Background()
	var out []core.Row
	for {
		r, err := c.Next(ctx)
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
}

func TestChunkResult_SingleChunkDone(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: []core.Row{row(1), row(2), row(3)}, Bytes: 30, NextCursor: "", Done: true},
		},
		errs: []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	if cr == nil {
		t.Fatal("NewChunkResult returned nil")
	}
	defer cr.Close()

	rows, err := drainAll(t, cr)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("drain terminal error: want io.EOF, got %v", err)
	}
	if got, want := len(rows), 3; got != want {
		t.Fatalf("row count: want %d, got %d", want, got)
	}
	rc, bytes, truncated := cr.Stats()
	if rc != 3 {
		t.Errorf("Stats rowCount: want 3, got %d", rc)
	}
	if bytes != 30 {
		t.Errorf("Stats bytes: want 30, got %d", bytes)
	}
	if truncated {
		t.Errorf("Stats truncated: want false, got true")
	}
}

func TestChunkResult_TwoChunks(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: []core.Row{row("a"), row("b")}, Bytes: 10, NextCursor: "c1", Done: false},
			{Rows: []core.Row{row("c"), row("d")}, Bytes: 20, NextCursor: "", Done: true},
		},
		errs: []error{nil, nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	defer cr.Close()

	rows, err := drainAll(t, cr)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("drain terminal error: want io.EOF, got %v", err)
	}
	if got, want := len(rows), 4; got != want {
		t.Fatalf("row count: want %d, got %d", want, got)
	}
	rc, bytes, truncated := cr.Stats()
	if rc != 4 || bytes != 30 || truncated {
		t.Errorf("Stats: want (4, 30, false), got (%d, %d, %v)", rc, bytes, truncated)
	}
}

func TestChunkResult_CursorPropagation(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: []core.Row{row(1)}, Bytes: 1, NextCursor: "c1", Done: false},
			{Rows: []core.Row{row(2)}, Bytes: 1, NextCursor: "", Done: true},
		},
		errs: []error{nil, nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	defer cr.Close()

	if _, err := drainAll(t, cr); !errors.Is(err, io.EOF) {
		t.Fatalf("drain: want io.EOF, got %v", err)
	}
	calls := f.callsCopy()
	if len(calls) < 2 {
		t.Fatalf("expected >=2 Fetch calls, got %d", len(calls))
	}
	if calls[0] != "" {
		t.Errorf("first cursor: want empty, got %q", calls[0])
	}
	if calls[1] != "c1" {
		t.Errorf("second cursor: want %q, got %q", "c1", calls[1])
	}
}

func TestChunkResult_TruncationMaxRows(t *testing.T) {
	rows := []core.Row{row(1), row(2), row(3), row(4), row(5)}
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: rows, Bytes: 50, NextCursor: "", Done: true},
		},
		errs: []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 2)
	defer cr.Close()

	got, err := drainAll(t, cr)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("drain: want io.EOF, got %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("row count: want 2, got %d", len(got))
	}
	rc, bytes, truncated := cr.Stats()
	if rc != 2 {
		t.Errorf("Stats rowCount: want 2, got %d", rc)
	}
	if bytes != 50 {
		t.Errorf("Stats bytes: want 50 (chunk bytes as fetched), got %d", bytes)
	}
	if !truncated {
		t.Errorf("Stats truncated: want true")
	}
}

func TestChunkResult_TruncationAcrossChunks(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: []core.Row{row(1), row(2)}, Bytes: 20, NextCursor: "c1", Done: false},
			{Rows: []core.Row{row(3), row(4)}, Bytes: 20, NextCursor: "", Done: true},
		},
		errs: []error{nil, nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 3)
	defer cr.Close()

	got, err := drainAll(t, cr)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("drain: want io.EOF, got %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("row count: want 3, got %d", len(got))
	}
	rc, _, truncated := cr.Stats()
	if rc != 3 {
		t.Errorf("Stats rowCount: want 3, got %d", rc)
	}
	if !truncated {
		t.Errorf("Stats truncated: want true")
	}
}

func TestChunkResult_FetcherErrorMidStream(t *testing.T) {
	boom := errors.New("fetch failed")
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: []core.Row{row(1), row(2)}, Bytes: 10, NextCursor: "c1", Done: false},
			{},
		},
		errs: []error{nil, boom},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	defer cr.Close()

	ctx := context.Background()
	r1, err := cr.Next(ctx)
	if err != nil {
		t.Fatalf("Next #1: %v", err)
	}
	if r1.Values[0] != 1 {
		t.Errorf("Next #1 value: want 1, got %v", r1.Values[0])
	}
	r2, err := cr.Next(ctx)
	if err != nil {
		t.Fatalf("Next #2: %v", err)
	}
	if r2.Values[0] != 2 {
		t.Errorf("Next #2 value: want 2, got %v", r2.Values[0])
	}
	_, err = cr.Next(ctx)
	if err == nil || !errors.Is(err, boom) {
		t.Fatalf("Next #3: want wrapping boom, got %v", err)
	}
	_, err2 := cr.Next(ctx)
	if !errors.Is(err2, boom) {
		t.Fatalf("Next #4 sticky: want boom, got %v", err2)
	}
}

func TestChunkResult_CloseIdempotent(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{{Done: true}},
		errs:   []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	if err := cr.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := cr.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestChunkResult_NextAfterClose(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{{Done: true}},
		errs:   []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	if err := cr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, err := cr.Next(context.Background())
	if !errors.Is(err, base.ErrClosed) {
		t.Fatalf("post-Close Next: want ErrClosed, got %v", err)
	}
}

func TestChunkResult_EmptyResult(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{{Rows: nil, Bytes: 0, NextCursor: "", Done: true}},
		errs:   []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	defer cr.Close()

	_, err := cr.Next(context.Background())
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Next on empty: want io.EOF, got %v", err)
	}
	rc, bytes, truncated := cr.Stats()
	if rc != 0 || bytes != 0 || truncated {
		t.Errorf("Stats empty: want (0, 0, false), got (%d, %d, %v)", rc, bytes, truncated)
	}
}

func TestChunkResult_NilFetcher(t *testing.T) {
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, nil, 0)
	if cr != nil {
		t.Fatalf("nil fetcher: want nil ChunkResult, got %v", cr)
	}
}

func TestChunkResult_MaxRowsUnbounded(t *testing.T) {
	rows := make([]core.Row, 1000)
	for i := range rows {
		rows[i] = row(i)
	}
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: rows, Bytes: 1000, NextCursor: "", Done: true},
		},
		errs: []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	defer cr.Close()

	got, err := drainAll(t, cr)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("drain: want io.EOF, got %v", err)
	}
	if len(got) != 1000 {
		t.Fatalf("row count: want 1000, got %d", len(got))
	}
	rc, _, truncated := cr.Stats()
	if rc != 1000 {
		t.Errorf("Stats rowCount: want 1000, got %d", rc)
	}
	if truncated {
		t.Errorf("Stats truncated: want false on unbounded")
	}
}

func TestChunkResult_ConcurrencySafety(t *testing.T) {
	rows := make([]core.Row, 200)
	for i := range rows {
		rows[i] = row(i)
	}
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: rows, Bytes: 200, NextCursor: "", Done: true},
		},
		errs: []error{nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	defer cr.Close()

	const goroutines = 4
	var wg sync.WaitGroup
	var mu sync.Mutex
	observed := 0
	ctx := context.Background()
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				_, err := cr.Next(ctx)
				if err != nil {
					return
				}
				mu.Lock()
				observed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	rc, _, _ := cr.Stats()
	if int64(observed) != rc {
		t.Fatalf("observed rows %d != Stats rowCount %d", observed, rc)
	}
	if rc != 200 {
		t.Fatalf("Stats rowCount: want 200, got %d", rc)
	}
}

func TestChunkResult_StickyErrorWinsOverClose(t *testing.T) {
	boom := errors.New("boom")
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: nil, Bytes: 0, NextCursor: "", Done: false},
			{},
		},
		errs: []error{nil, boom},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	if cr == nil {
		t.Fatal("NewChunkResult returned nil")
	}

	ctx := context.Background()

	var lastErr error
	for i := 0; i < 4; i++ {
		_, lastErr = cr.Next(ctx)
		if lastErr != nil && errors.Is(lastErr, boom) {
			break
		}
	}
	if lastErr == nil || !errors.Is(lastErr, boom) {
		t.Fatalf("expected wrapped boom after driving Next, got %v", lastErr)
	}

	if cerr := cr.Close(); cerr != nil {
		t.Fatalf("Close after sticky error: want nil, got %v", cerr)
	}

	_, err := cr.Next(ctx)
	if err == nil || !errors.Is(err, boom) {
		t.Fatalf("Next after Close: want wrapping boom (sticky), got %v", err)
	}
	if errors.Is(err, base.ErrClosed) {
		t.Fatalf("Next after Close: must NOT match base.ErrClosed, got %v", err)
	}
}

func TestChunkResult_Columns(t *testing.T) {
	f := &scriptedFetcher{
		chunks: []base.Chunk{
			{Rows: []core.Row{row("a", 1)}, Columns: []string{"name", "n"}, NextCursor: "c1", Done: false},
			{Rows: []core.Row{row("b", 2)}, Done: true},
		},
		errs: []error{nil, nil},
	}
	cr := base.NewChunkResult(fakeJobHandle{id: "j", src: "bq"}, f, 0)
	if cr == nil {
		t.Fatal("NewChunkResult returned nil")
	}
	defer cr.Close()

	if got := cr.Columns(); got != nil {
		t.Fatalf("Columns before any Fetch: want nil, got %v", got)
	}

	rows, err := drainAll(t, cr)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("drain terminal error: want io.EOF, got %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("row count: want 2, got %d", len(rows))
	}

	want := []string{"name", "n"}
	got := cr.Columns()
	if len(got) != len(want) {
		t.Fatalf("Columns after drain: want %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("Columns[%d]: want %q, got %q", i, want[i], got[i])
		}
	}
}
