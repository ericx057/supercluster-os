package base_test

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type fakeAliasingCursor struct {
	mu     sync.Mutex
	buf    map[string]any
	idx    int
	nRows  int
	closed atomic.Int32
}

func (c *fakeAliasingCursor) Next(ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.idx >= c.nRows {
		return false
	}
	if c.buf == nil {
		c.buf = map[string]any{}
	}
	c.buf["_id"] = c.idx
	c.idx++
	return true
}

func (c *fakeAliasingCursor) Doc() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf
}

func (c *fakeAliasingCursor) Err() error { return nil }

func (c *fakeAliasingCursor) Close() error {
	c.closed.Add(1)
	return nil
}

func TestStreamFromDocCursor_RequiresFreshMapPerRow(t *testing.T) {
	t.Parallel()
	const rows = 3
	fc := &fakeAliasingCursor{nRows: rows}
	out, errCh := base.StreamFromDocCursor(context.Background(), fc, base.DocStreamOptions{ChannelBuffer: rows + 1})

	var collected []map[string]any
	for d := range out {
		collected = append(collected, d)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("aliasing-cursor stream returned err=%v, want nil EOS", err)
	}
	if len(collected) != rows {
		t.Fatalf("got %d docs, want %d", len(collected), rows)
	}

	first := reflect.ValueOf(collected[0]).Pointer()
	for i := 1; i < len(collected); i++ {
		got := reflect.ValueOf(collected[i]).Pointer()
		if got != first {
			t.Fatalf("collected[%d] pointer = %x, want %x — base appears "+
				"to defensively copy now; the contract on DocumentCursor.Doc() "+
				"must be reconsidered", i, got, first)
		}
	}
	lastID := rows - 1
	for i, m := range collected {
		if id, _ := m["_id"].(int); id != lastID {
			t.Errorf("collected[%d][_id] = %d, want %d (last-write-wins "+
				"observable behaviour of an aliased map)", i, id, lastID)
		}
	}
	if c := fc.closed.Load(); c != 1 {
		t.Errorf("Close called %d times, want 1", c)
	}
}

type fakeBackpressureCursor struct {
	started chan int
	gate    chan struct{}
	idx     int
	maxRows int
	closed  atomic.Int32
}

func (c *fakeBackpressureCursor) Next(ctx context.Context) bool {
	if c.idx >= c.maxRows {
		return false
	}
	select {
	case c.started <- c.idx:
	case <-ctx.Done():
		return false
	}
	select {
	case <-c.gate:
	case <-ctx.Done():
		return false
	}
	c.idx++
	return true
}

func (c *fakeBackpressureCursor) Doc() map[string]any {
	return map[string]any{"_id": c.idx - 1}
}

func (c *fakeBackpressureCursor) Err() error { return nil }

func (c *fakeBackpressureCursor) Close() error {
	c.closed.Add(1)
	return nil
}

func TestStreamFromDocCursor_DeterministicBackpressure(t *testing.T) {
	t.Parallel()
	fc := &fakeBackpressureCursor{
		started: make(chan int, 1),
		gate:    make(chan struct{}, 1),
		maxRows: 4,
	}
	const bufCap = 2
	out, errCh := base.StreamFromDocCursor(context.Background(), fc, base.DocStreamOptions{ChannelBuffer: bufCap})

	waitStarted := func(want int) {
		t.Helper()
		select {
		case got := <-fc.started:
			if got != want {
				t.Fatalf("started row = %d, want %d", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("producer did not enter Next for row %d within 2s", want)
		}
	}
	release := func() {
		t.Helper()
		fc.gate <- struct{}{}
	}
	readOne := func() int {
		t.Helper()
		select {
		case d, ok := <-out:
			if !ok {
				t.Fatal("channel closed mid-test")
			}
			return d["_id"].(int)
		case <-time.After(2 * time.Second):
			t.Fatal("read timed out")
			return -1
		}
	}

	waitStarted(0)
	release()
	waitStarted(1)
	release()
	waitStarted(2)
	release()

	deadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case got := <-fc.started:
			t.Fatalf("producer advanced to row %d while channel was full — backpressure broken", got)
		default:
		}
		time.Sleep(time.Millisecond)
	}

	if id := readOne(); id != 0 {
		t.Fatalf("first drained id = %d, want 0", id)
	}
	waitStarted(3)

	if id := readOne(); id != 1 {
		t.Fatalf("drained id = %d, want 1", id)
	}
	if id := readOne(); id != 2 {
		t.Fatalf("drained id = %d, want 2", id)
	}
	release()
	if id := readOne(); id != 3 {
		t.Fatalf("drained id = %d, want 3", id)
	}

	for range out {
	}
	if err := <-errCh; err != nil {
		t.Fatalf("backpressure stream errCh returned %v, want nil", err)
	}
	if c := fc.closed.Load(); c != 1 {
		t.Errorf("Close called %d times, want 1", c)
	}
}
