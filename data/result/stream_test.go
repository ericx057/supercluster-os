package result

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeSource struct {
	rows    []Row
	idx     atomic.Int32
	delay   time.Duration
	closed  atomic.Bool
	mu      sync.Mutex
	nextErr error
}

func (s *fakeSource) Next(ctx context.Context) (Row, bool, error) {
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return Row{}, false, ctx.Err()
		}
	}
	s.mu.Lock()
	if s.nextErr != nil {
		err := s.nextErr
		s.nextErr = nil
		s.mu.Unlock()
		return Row{}, false, err
	}
	s.mu.Unlock()
	i := int(s.idx.Add(1)) - 1
	if i >= len(s.rows) {
		return Row{}, false, nil
	}
	return s.rows[i], true, nil
}

func (s *fakeSource) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *fakeSource) wasClosed() bool { return s.closed.Load() }

func TestStreamManager_Open_RespectsConcurrencyCap(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{MaxConcurrentStreams: 2}})
	src := func() *fakeSource { return &fakeSource{rows: stringRows("k", "a", "b")} }

	s1, err := mgr.Open(context.Background(), "tenant-a", src(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	s2, err := mgr.Open(context.Background(), "tenant-a", src(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	if _, err := mgr.Open(context.Background(), "tenant-a", src(), nil, PolicyMeta{}); err == nil {
		t.Fatal("Open 3 should have hit cap")
	} else {
		ce, ok := err.(*core.Error)
		if !ok || ce.Code != core.RATE_LIMITED {
			t.Fatalf("err = %v, want RATE_LIMITED", err)
		}
	}
	_ = s1.Close()
	_ = s2.Close()
}

func TestStreamManager_Open_CapIsPerTenant(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{MaxConcurrentStreams: 1}})
	src := func() *fakeSource { return &fakeSource{rows: stringRows("k", "a")} }

	s1, err := mgr.Open(context.Background(), "tenant-a", src(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open A: %v", err)
	}
	s2, err := mgr.Open(context.Background(), "tenant-b", src(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open B should succeed (different tenant): %v", err)
	}
	_ = s1.Close()
	_ = s2.Close()
}

func TestStreamManager_Open_CapReleasesOnClose(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{MaxConcurrentStreams: 1}})
	src := func() *fakeSource { return &fakeSource{rows: stringRows("k", "a")} }

	s, err := mgr.Open(context.Background(), "t", src(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = s.Close()
	s2, err := mgr.Open(context.Background(), "t", src(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open after close: %v", err)
	}
	_ = s2.Close()
}

func TestStream_Next_DeliversAllRows_InOrder(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}})
	src := &fakeSource{rows: stringRows("k", "a", "b", "c")}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	var got []string
	for {
		row, ok, err := s.Next(context.Background())
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			break
		}
		got = append(got, row.Columns[0].Value.StringVal)
	}
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("got %v, want [a b c]", got)
	}
}

func TestStream_Next_AppliesPerRowStages(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}})
	src := &fakeSource{rows: stringRows("k", "skip", "keep")}
	rf := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("keep")},
	}}
	s, err := mgr.Open(context.Background(), "t", src, []Stage{rf}, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	var got []string
	for {
		row, ok, err := s.Next(context.Background())
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			break
		}
		got = append(got, row.Columns[0].Value.StringVal)
	}
	if len(got) != 1 || got[0] != "keep" {
		t.Fatalf("got %v, want [keep]", got)
	}
}

func TestStream_Next_PropagatesSourceError(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}})
	src := &fakeSource{rows: stringRows("k", "a"), nextErr: errors.New("upstream boom")}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	for {
		_, _, err := s.Next(context.Background())
		if err != nil {
			if err.Error() != "upstream boom" {
				t.Fatalf("err = %v, want upstream boom", err)
			}
			return
		}
	}
}

func TestStream_Next_ConsumerCtxCancel_PropagatesToSource(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}, BufferSize: 1})
	src := &fakeSource{rows: makeManyRows("k", 1000), delay: 10 * time.Millisecond}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = s.Next(ctx)
	if err == nil {
		t.Fatal("expected ctx error, got nil")
	}
	_ = s.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if src.wasClosed() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("source not closed after consumer cancel")
}

func TestStream_BoundedBuffer_AppliesBackpressure(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}, BufferSize: 1})
	const totalRows = 50
	src := &fakeSource{rows: makeManyRows("k", totalRows)}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	for i := 0; i < 5; i++ {
		_, ok, err := s.Next(context.Background())
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			t.Fatalf("EOF early at i=%d", i)
		}
		time.Sleep(2 * time.Millisecond)
	}
	idx := int(src.idx.Load())
	if idx > 5+2 {
		t.Fatalf("producer raced ahead: idx=%d, want <= 7", idx)
	}
}

func TestStream_StreamMaxBytes_TerminatesWithResultTooLarge(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{StreamMaxBytes: 4}, BufferSize: 1})
	src := &fakeSource{rows: stringRows("k", "12", "34", "56")}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	for {
		_, ok, err := s.Next(context.Background())
		if err != nil {
			ce, isCore := err.(*core.Error)
			if !isCore || ce.Code != core.RESULT_TOO_LARGE {
				t.Fatalf("err = %v, want RESULT_TOO_LARGE", err)
			}
			return
		}
		if !ok {
			t.Fatal("stream ended without RESULT_TOO_LARGE")
		}
	}
}

func TestStream_StreamMaxDuration_TerminatesWithStreamAbandoned(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{
		Limits:     LimitsConfig{StreamMaxDuration: 20 * time.Millisecond},
		BufferSize: 1,
	})
	src := &fakeSource{rows: makeManyRows("k", 100), delay: 100 * time.Millisecond}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	_, _, err = s.Next(context.Background())
	if err == nil {
		t.Fatal("expected STREAM_ABANDONED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.STREAM_ABANDONED {
		t.Fatalf("err = %v, want STREAM_ABANDONED", err)
	}
}

func TestStream_IdleTimeout_TerminatesWithStreamAbandoned(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{
		Limits:     LimitsConfig{StreamIdleTimeout: 30 * time.Millisecond},
		BufferSize: 4,
	})
	src := &fakeSource{rows: makeManyRows("k", 100)}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	for i := 0; i < 2; i++ {
		if _, _, err := s.Next(context.Background()); err != nil {
			t.Fatalf("Next: %v", err)
		}
	}
	time.Sleep(80 * time.Millisecond)
	_, _, err = s.Next(context.Background())
	if err == nil {
		t.Fatal("expected STREAM_ABANDONED after idle, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.STREAM_ABANDONED {
		t.Fatalf("err = %v, want STREAM_ABANDONED", err)
	}
}

func TestStream_TimerAfterProducerExit_DoesNotPanic(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{
		Limits:     LimitsConfig{StreamIdleTimeout: 5 * time.Millisecond, StreamMaxDuration: 10 * time.Millisecond},
		BufferSize: 4,
	})
	s, err := mgr.Open(context.Background(), "t", &fakeSource{}, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	<-s.done
	time.Sleep(30 * time.Millisecond)
}

func TestStream_Close_IsIdempotent(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}})
	src := &fakeSource{rows: stringRows("k", "a")}
	s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestStream_Close_ReleasesSlot(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{MaxConcurrentStreams: 1}})
	src := func() *fakeSource { return &fakeSource{rows: stringRows("k", "a", "b")} }
	for i := 0; i < 5; i++ {
		s, err := mgr.Open(context.Background(), "t", src(), nil, PolicyMeta{})
		if err != nil {
			t.Fatalf("iter %d Open: %v", i, err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("iter %d Close: %v", i, err)
		}
	}
}

func TestStream_Stats_ReflectsAccumulators(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}})
	src := &fakeSource{rows: stringRows("k", "skip", "keep")}
	rf := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("keep")},
	}}
	s, err := mgr.Open(context.Background(), "t", src, []Stage{rf}, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	for {
		_, ok, err := s.Next(context.Background())
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			break
		}
	}
	st := s.Stats()
	if st.RowsDropped != 1 {
		t.Fatalf("RowsDropped = %d, want 1", st.RowsDropped)
	}
}

func TestStream_NoGoroutineLeak_AfterClose(t *testing.T) {
	t.Parallel()
	mgr := NewStreamManager(StreamConfig{Limits: LimitsConfig{}, BufferSize: 1})
	for i := 0; i < 10; i++ {
		src := &fakeSource{rows: stringRows("k", "a", "b", "c")}
		s, err := mgr.Open(context.Background(), "t", src, nil, PolicyMeta{})
		if err != nil {
			t.Fatalf("Open %d: %v", i, err)
		}
		if _, _, err := s.Next(context.Background()); err != nil {
			t.Fatalf("Next %d: %v", i, err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close %d: %v", i, err)
		}
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if src.wasClosed() {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if !src.wasClosed() {
			t.Fatalf("iter %d source not closed by producer", i)
		}
	}
}

func makeManyRows(name string, n int) []Row {
	rows := make([]Row, n)
	for i := range rows {
		rows[i] = Row{Columns: []Column{{Name: name, Kind: KindString, Value: Value{StringVal: "x"}}}}
	}
	return rows
}
