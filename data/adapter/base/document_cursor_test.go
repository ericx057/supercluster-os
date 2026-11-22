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

type fakeDocCursor struct {
	mu        sync.Mutex
	docs      []map[string]any
	idx       int
	fetched   atomic.Int32
	closeCnt  atomic.Int32
	failAfter int
	closeErr  error
}

var errDocInjected = errors.New("injected doc cursor error")

func (c *fakeDocCursor) Next(ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failAfter > 0 && c.idx >= c.failAfter {
		return false
	}
	if c.idx >= len(c.docs) {
		return false
	}
	c.idx++
	c.fetched.Add(1)
	return true
}

func (c *fakeDocCursor) Doc() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.idx == 0 || c.idx > len(c.docs) {
		return nil
	}
	return c.docs[c.idx-1]
}

func (c *fakeDocCursor) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failAfter > 0 && c.idx >= c.failAfter {
		return errDocInjected
	}
	return nil
}

func (c *fakeDocCursor) Close() error {
	c.closeCnt.Add(1)
	return c.closeErr
}

func TestStreamFromDocCursor_NilCursor(t *testing.T) {
	t.Parallel()
	out, errCh := base.StreamFromDocCursor(context.Background(), nil, base.DocStreamOptions{})

	if _, ok := <-out; ok {
		t.Fatal("nil-cursor stream yielded a document")
	}
	err := <-errCh
	if err == nil {
		t.Fatal("nil-cursor stream returned nil error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "stream_nil_doc_cursor" {
		t.Errorf("err message = %q, want stream_nil_doc_cursor", ce.Message)
	}
}

func TestStreamFromDocCursor_CleanEOS(t *testing.T) {
	t.Parallel()
	fc := &fakeDocCursor{docs: []map[string]any{
		{"_id": 1, "name": "a"},
		{"_id": 2, "name": "b"},
		{"_id": 3, "name": "c"},
	}}
	out, errCh := base.StreamFromDocCursor(context.Background(), fc, base.DocStreamOptions{ChannelBuffer: 8})

	var got []int
	for d := range out {
		got = append(got, d["_id"].(int))
	}
	if err := <-errCh; err != nil {
		t.Fatalf("clean EOS errCh returned %v, want nil", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d docs, want 3", len(got))
	}
	for i, v := range got {
		if v != i+1 {
			t.Errorf("doc %d _id = %d, want %d", i, v, i+1)
		}
	}
	if c := fc.closeCnt.Load(); c != 1 {
		t.Errorf("Close called %d times, want 1", c)
	}
}

func TestStreamFromDocCursor_CursorErr(t *testing.T) {
	t.Parallel()
	fc := &fakeDocCursor{
		docs: []map[string]any{
			{"_id": 1},
			{"_id": 2},
			{"_id": 3},
		},
		failAfter: 1,
	}
	out, errCh := base.StreamFromDocCursor(context.Background(), fc, base.DocStreamOptions{ChannelBuffer: 8})
	for range out {
	}
	err := <-errCh
	if err == nil {
		t.Fatal("cursor-err stream returned nil error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if !errors.Is(err, errDocInjected) {
		t.Error("injected cause not preserved via errors.Is")
	}
	if c := fc.closeCnt.Load(); c != 1 {
		t.Errorf("Close called %d times after cursor err, want 1", c)
	}
}

func TestStreamFromDocCursor_CtxCancelDuringPump(t *testing.T) {
	t.Parallel()
	docs := make([]map[string]any, 1000)
	for i := range docs {
		docs[i] = map[string]any{"_id": i}
	}
	fc := &fakeDocCursor{docs: docs}
	ctx, cancel := context.WithCancel(context.Background())
	out, errCh := base.StreamFromDocCursor(ctx, fc, base.DocStreamOptions{ChannelBuffer: 4})

	if _, ok := <-out; !ok {
		t.Fatal("stream closed before any doc emitted")
	}
	cancel()

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
drain:
	for {
		select {
		case _, ok := <-out:
			if !ok {
				break drain
			}
		case <-timer.C:
			t.Fatal("stream did not close within 2s after ctx cancel")
		}
	}
	err := <-errCh
	if err == nil {
		t.Fatal("ctx-cancel stream returned nil error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("err code = %v, want QUERY_TIMEOUT", ce.Code)
	}
	if c := fc.closeCnt.Load(); c != 1 {
		t.Errorf("Close called %d times after ctx cancel, want 1", c)
	}
}

func TestStreamFromDocCursor_Backpressure(t *testing.T) {
	t.Parallel()
	docs := make([]map[string]any, 100)
	for i := range docs {
		docs[i] = map[string]any{"_id": i}
	}
	fc := &fakeDocCursor{docs: docs}
	const bufCap = 2
	out, errCh := base.StreamFromDocCursor(context.Background(), fc, base.DocStreamOptions{ChannelBuffer: bufCap})

	consumed := 0
	for d := range out {
		consumed++
		_ = d
		if consumed == bufCap {
			time.Sleep(30 * time.Millisecond)
			break
		}
	}
	fetched := int(fc.fetched.Load())
	if fetched > consumed+bufCap+1 {
		t.Fatalf("backpressure broken: fetched=%d consumed=%d buf=%d", fetched, consumed, bufCap)
	}
	for range out {
	}
	<-errCh
}

func TestStreamFromDocCursor_DefaultBufferOnNonPositive(t *testing.T) {
	t.Parallel()
	const wantDefault = 16
	cases := []struct {
		name string
		opts base.DocStreamOptions
	}{
		{"zero", base.DocStreamOptions{ChannelBuffer: 0}},
		{"negative", base.DocStreamOptions{ChannelBuffer: -1}},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			fc := &fakeDocCursor{docs: nil}
			out, errCh := base.StreamFromDocCursor(context.Background(), fc, c.opts)
			if got := cap(out); got != wantDefault {
				t.Errorf("cap(out) = %d, want %d (defaultDocStreamBuffer)", got, wantDefault)
			}
			for range out {
			}
			<-errCh
		})
	}
}
