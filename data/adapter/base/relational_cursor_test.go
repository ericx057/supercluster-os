package base_test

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

type fakeCursor struct {
	mu        sync.Mutex
	rows      [][]any
	idx       int
	fetched   atomic.Int32
	closeCnt  atomic.Int32
	failAfter int
	closeErr  error
}

var errInjected = errors.New("injected cursor error")

func (c *fakeCursor) Next(ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failAfter > 0 && c.idx >= c.failAfter {
		return false
	}
	if c.idx >= len(c.rows) {
		return false
	}
	c.idx++
	c.fetched.Add(1)
	return true
}

func (c *fakeCursor) Row() []any {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.idx == 0 || c.idx > len(c.rows) {
		return nil
	}
	return c.rows[c.idx-1]
}

func (c *fakeCursor) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failAfter > 0 && c.idx >= c.failAfter {
		return errInjected
	}
	return nil
}

func (c *fakeCursor) Close() error {
	c.closeCnt.Add(1)
	return c.closeErr
}

func TestRelational_Cursor_DeliversRowsInOrder(t *testing.T) {
	t.Parallel()
	fc := &fakeCursor{rows: [][]any{{1}, {2}, {3}, {4}, {5}}}
	out, errCh := base.StreamFromCursor(context.Background(), fc, base.StreamOptions{ChannelBuffer: 8})

	var got []int
	for r := range out {
		got = append(got, r[0].(int))
	}
	if err := <-errCh; err != nil {
		t.Fatalf("unexpected stream err: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("got %d rows, want 5", len(got))
	}
	for i, v := range got {
		if v != i+1 {
			t.Errorf("row %d = %d, want %d", i, v, i+1)
		}
	}
	if c := fc.closeCnt.Load(); c != 1 {
		t.Errorf("Close called %d times, want 1", c)
	}
}

func TestRelational_Cursor_BackpressureBlocksOnSlowConsumer(t *testing.T) {
	t.Parallel()
	rows := make([][]any, 100)
	for i := range rows {
		rows[i] = []any{i}
	}
	fc := &fakeCursor{rows: rows}
	out, errCh := base.StreamFromCursor(context.Background(), fc, base.StreamOptions{ChannelBuffer: 4})

	consumed := 0
	for r := range out {
		consumed++
		_ = r
		if consumed == 4 {
			time.Sleep(30 * time.Millisecond)
			break
		}
	}
	fetched := int(fc.fetched.Load())
	if fetched > consumed+4+1 {
		t.Fatalf("backpressure broken: fetched=%d consumed=%d buf=4", fetched, consumed)
	}
	for range out {
	}
	<-errCh
}

func TestRelational_Cursor_PropagatesCtxCancel(t *testing.T) {
	t.Parallel()
	rows := make([][]any, 1000)
	for i := range rows {
		rows[i] = []any{i}
	}
	fc := &fakeCursor{rows: rows}
	ctx, cancel := context.WithCancel(context.Background())
	out, errCh := base.StreamFromCursor(ctx, fc, base.StreamOptions{ChannelBuffer: 4})

	if _, ok := <-out; !ok {
		t.Fatal("stream closed immediately, no rows produced")
	}
	cancel()

	timer := time.NewTimer(time.Second)
	for {
		select {
		case _, ok := <-out:
			if !ok {
				goto checkErr
			}
		case <-timer.C:
			t.Fatal("stream did not close within 1s after ctx cancel")
		}
	}
checkErr:
	err := <-errCh
	if err == nil {
		t.Fatal("stream err channel returned nil after ctx cancel")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("stream err is %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("err code = %v, want QUERY_TIMEOUT", ce.Code)
	}
	if c := fc.closeCnt.Load(); c != 1 {
		t.Errorf("Close called %d times after cancel, want 1", c)
	}
}

func TestRelational_Cursor_PropagatesCursorError(t *testing.T) {
	t.Parallel()
	fc := &fakeCursor{
		rows:      [][]any{{1}, {2}, {3}, {4}, {5}},
		failAfter: 3,
	}
	out, errCh := base.StreamFromCursor(context.Background(), fc, base.StreamOptions{ChannelBuffer: 8})
	for range out {
	}
	err := <-errCh
	if err == nil {
		t.Fatal("stream err channel returned nil after cursor err")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("stream err is %T, want *core.Error", err)
	}
	if !errors.Is(err, errInjected) {
		t.Errorf("expected injected cause preserved on Unwrap, not present")
	}
}

func TestRelational_Cursor_ClosesCursorOnExit(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func() *fakeCursor
		drain func(out <-chan []any, cancel context.CancelFunc)
	}{
		{
			name: "happy",
			setup: func() *fakeCursor {
				return &fakeCursor{rows: [][]any{{1}, {2}}}
			},
			drain: func(out <-chan []any, _ context.CancelFunc) {
				for range out {
				}
			},
		},
		{
			name: "ctx_cancel",
			setup: func() *fakeCursor {
				rows := make([][]any, 100)
				for i := range rows {
					rows[i] = []any{i}
				}
				return &fakeCursor{rows: rows}
			},
			drain: func(out <-chan []any, cancel context.CancelFunc) {
				_, _ = <-out
				cancel()
				for range out {
				}
			},
		},
		{
			name: "cursor_err",
			setup: func() *fakeCursor {
				return &fakeCursor{rows: [][]any{{1}, {2}, {3}}, failAfter: 1}
			},
			drain: func(out <-chan []any, _ context.CancelFunc) {
				for range out {
				}
			},
		},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			fc := c.setup()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			out, errCh := base.StreamFromCursor(ctx, fc, base.StreamOptions{ChannelBuffer: 4})
			c.drain(out, cancel)
			<-errCh
			if got := fc.closeCnt.Load(); got != 1 {
				t.Errorf("Close called %d times, want 1", got)
			}
		})
	}
}

func TestRelational_Cursor_DefaultBuffer(t *testing.T) {
	t.Parallel()
	fc := &fakeCursor{rows: [][]any{{1}}}
	out, errCh := base.StreamFromCursor(context.Background(), fc, base.StreamOptions{})
	for range out {
	}
	if err := <-errCh; err != nil {
		t.Fatalf("default-options stream returned err: %v", err)
	}
}

func TestRelational_Cursor_NilCursorRejected(t *testing.T) {
	t.Parallel()
	out, errCh := base.StreamFromCursor(context.Background(), nil, base.StreamOptions{})
	for range out {
	}
	err := <-errCh
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code %v, want INTERNAL_ERROR", ce.Code)
	}
}
