package base_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func newTestBase(t *testing.T) *base.BaseAdapter {
	t.Helper()
	b, err := base.NewBaseAdapter("warehouse-test",
		base.WithObserver(&stubObserver{}),
		base.WithSandbox(&stubSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return b
}

type fakeJobHandle struct{ id, src string }

func (f fakeJobHandle) ID() string     { return f.id }
func (f fakeJobHandle) Source() string { return f.src }

type fakeSubmitter struct {
	n   int
	h   base.JobHandle
	err error
}

func (f *fakeSubmitter) Submit(_ context.Context, _ base.Query) (base.JobHandle, error) {
	f.n++
	return f.h, f.err
}

type fakePoller struct {
	n     int
	state base.JobState
	err   error
}

func (f *fakePoller) Poll(_ context.Context, _ base.JobHandle) (base.JobState, error) {
	f.n++
	return f.state, f.err
}

type fakeEstimator struct {
	n   int
	est base.Estimate
	err error
}

func (f *fakeEstimator) Estimate(_ context.Context, _ base.Query) (base.Estimate, error) {
	f.n++
	return f.est, f.err
}

type fakeCanceller struct {
	n   int
	err error
}

func (f *fakeCanceller) Cancel(_ context.Context, _ base.JobHandle) error {
	f.n++
	return f.err
}

type fakeChunkFetcher struct {
	n      int
	cursor string
	chunk  base.Chunk
	err    error
}

func (f *fakeChunkFetcher) Fetch(_ context.Context, _ base.JobHandle, cursor string) (base.Chunk, error) {
	f.n++
	f.cursor = cursor
	return f.chunk, f.err
}

type fakes struct {
	sub *fakeSubmitter
	pol *fakePoller
	est *fakeEstimator
	can *fakeCanceller
	cf  *fakeChunkFetcher
}

func allFakes() (base.Hooks, *fakes) {
	f := &fakes{
		sub: &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}},
		pol: &fakePoller{state: base.JobSucceeded},
		est: &fakeEstimator{est: base.Estimate{BytesScanned: 42, Credits: 1.5, DryRunID: "dr-1"}},
		can: &fakeCanceller{},
		cf:  &fakeChunkFetcher{chunk: base.Chunk{Bytes: 7, NextCursor: "c2", Done: true}},
	}
	return base.Hooks{
		Submitter:    f.sub,
		Poller:       f.pol,
		Estimator:    f.est,
		Canceller:    f.can,
		ChunkFetcher: f.cf,
	}, f
}

func TestWarehouseAdapter_EmbedsBaseAdapter(t *testing.T) {
	t.Parallel()
	_ = (&base.WarehouseAdapter{}).BaseAdapter
}

func TestNewWarehouseAdapter_NilBase(t *testing.T) {
	t.Parallel()
	hooks, _ := allFakes()
	w, err := base.NewWarehouseAdapter(nil, hooks)
	if err == nil {
		t.Fatal("NewWarehouseAdapter(nil, validHooks) returned nil error")
	}
	if w != nil {
		t.Errorf("NewWarehouseAdapter(nil, validHooks) returned non-nil adapter: %v", w)
	}
	if !strings.Contains(err.Error(), "nil BaseAdapter") {
		t.Errorf("err = %q, want substring %q", err.Error(), "nil BaseAdapter")
	}
}

func TestNewWarehouseAdapter_AllHooksMissing(t *testing.T) {
	t.Parallel()
	b := newTestBase(t)
	w, err := base.NewWarehouseAdapter(b, base.Hooks{})
	if err == nil {
		t.Fatal("NewWarehouseAdapter(b, Hooks{}) returned nil error")
	}
	if w != nil {
		t.Errorf("expected nil adapter on validation error, got %v", w)
	}
	msg := err.Error()
	for _, want := range []string{"Submitter", "Poller", "Estimator", "Canceller", "ChunkFetcher"} {
		if !strings.Contains(msg, want) {
			t.Errorf("err = %q, missing mention of hook %q", msg, want)
		}
	}
}

func TestNewWarehouseAdapter_PartialHooks(t *testing.T) {
	t.Parallel()
	b := newTestBase(t)
	hooks, _ := allFakes()
	hooks.Poller = nil
	hooks.ChunkFetcher = nil
	w, err := base.NewWarehouseAdapter(b, hooks)
	if err == nil {
		t.Fatal("NewWarehouseAdapter with partial hooks returned nil error")
	}
	if w != nil {
		t.Errorf("expected nil adapter on validation error, got %v", w)
	}
	msg := err.Error()
	for _, want := range []string{"Poller", "ChunkFetcher"} {
		if !strings.Contains(msg, want) {
			t.Errorf("err = %q, missing mention of hook %q", msg, want)
		}
	}
	for _, notWant := range []string{"Submitter", "Estimator", "Canceller"} {
		if strings.Contains(msg, notWant) {
			t.Errorf("err = %q, unexpectedly mentions present hook %q", msg, notWant)
		}
	}
}

func TestNewWarehouseAdapter_AllHooks(t *testing.T) {
	t.Parallel()
	b := newTestBase(t)
	hooks, _ := allFakes()
	w, err := base.NewWarehouseAdapter(b, hooks)
	if err != nil {
		t.Fatalf("NewWarehouseAdapter returned err: %v", err)
	}
	if w == nil {
		t.Fatal("NewWarehouseAdapter returned nil adapter")
	}
	if w.BaseAdapter != b {
		t.Errorf("WarehouseAdapter.BaseAdapter = %p, want %p", w.BaseAdapter, b)
	}
}

func TestWarehouseAdapter_HookPassthrough(t *testing.T) {
	t.Parallel()
	b := newTestBase(t)
	hooks, f := allFakes()
	w, err := base.NewWarehouseAdapter(b, hooks)
	if err != nil {
		t.Fatalf("NewWarehouseAdapter: %v", err)
	}

	ctx := context.Background()
	q := base.Query{SQL: "select 1", Project: "p"}

	t.Run("Submit", func(t *testing.T) {
		h, err := w.Submit(ctx, q)
		if err != nil {
			t.Fatalf("Submit err: %v", err)
		}
		if f.sub.n != 1 {
			t.Errorf("Submitter call count = %d, want 1", f.sub.n)
		}
		if h == nil || h.ID() != "job-1" {
			t.Errorf("Submit returned unexpected handle: %v", h)
		}
	})

	t.Run("Poll", func(t *testing.T) {
		state, err := w.Poll(ctx, fakeJobHandle{id: "x", src: "bq"})
		if err != nil {
			t.Fatalf("Poll err: %v", err)
		}
		if f.pol.n != 1 {
			t.Errorf("Poller call count = %d, want 1", f.pol.n)
		}
		if state != base.JobSucceeded {
			t.Errorf("Poll state = %v, want JobSucceeded", state)
		}
	})

	t.Run("Estimate", func(t *testing.T) {
		est, err := w.Estimate(ctx, q)
		if err != nil {
			t.Fatalf("Estimate err: %v", err)
		}
		if f.est.n != 1 {
			t.Errorf("Estimator call count = %d, want 1", f.est.n)
		}
		if est.BytesScanned != 42 || est.DryRunID != "dr-1" {
			t.Errorf("Estimate returned unexpected estimate: %+v", est)
		}
	})

	t.Run("Cancel", func(t *testing.T) {
		if err := w.Cancel(ctx, fakeJobHandle{id: "x", src: "bq"}); err != nil {
			t.Fatalf("Cancel err: %v", err)
		}
		if f.can.n != 1 {
			t.Errorf("Canceller call count = %d, want 1", f.can.n)
		}
	})

	t.Run("Fetch", func(t *testing.T) {
		chunk, err := w.Fetch(ctx, fakeJobHandle{id: "x", src: "bq"}, "cursor-A")
		if err != nil {
			t.Fatalf("Fetch err: %v", err)
		}
		if f.cf.n != 1 {
			t.Errorf("ChunkFetcher call count = %d, want 1", f.cf.n)
		}
		if f.cf.cursor != "cursor-A" {
			t.Errorf("Fetch cursor = %q, want %q", f.cf.cursor, "cursor-A")
		}
		if !chunk.Done || chunk.NextCursor != "c2" {
			t.Errorf("Fetch returned unexpected chunk: %+v", chunk)
		}
	})
}

func TestWarehouseAdapter_HookErrorPropagation(t *testing.T) {
	t.Parallel()
	b := newTestBase(t)
	hooks, f := allFakes()
	want := errors.New("hook-err")
	f.sub.err = want
	f.pol.err = want
	f.est.err = want
	f.can.err = want
	f.cf.err = want
	w, err := base.NewWarehouseAdapter(b, hooks)
	if err != nil {
		t.Fatalf("NewWarehouseAdapter: %v", err)
	}

	ctx := context.Background()
	q := base.Query{SQL: "x"}
	h := fakeJobHandle{id: "y", src: "bq"}

	if _, err := w.Submit(ctx, q); !errors.Is(err, want) {
		t.Errorf("Submit err = %v, want %v", err, want)
	}
	if _, err := w.Poll(ctx, h); !errors.Is(err, want) {
		t.Errorf("Poll err = %v, want %v", err, want)
	}
	if _, err := w.Estimate(ctx, q); !errors.Is(err, want) {
		t.Errorf("Estimate err = %v, want %v", err, want)
	}
	if err := w.Cancel(ctx, h); !errors.Is(err, want) {
		t.Errorf("Cancel err = %v, want %v", err, want)
	}
	if _, err := w.Fetch(ctx, h, ""); !errors.Is(err, want) {
		t.Errorf("Fetch err = %v, want %v", err, want)
	}
}

func TestJobState_String(t *testing.T) {
	t.Parallel()
	cases := []struct {
		state base.JobState
		want  string
	}{
		{base.JobPending, "pending"},
		{base.JobRunning, "running"},
		{base.JobSucceeded, "succeeded"},
		{base.JobFailed, "failed"},
		{base.JobCancelled, "cancelled"},
		{base.JobState(99), "unknown(99)"},
	}
	for _, c := range cases {
		c := c
		t.Run(c.want, func(t *testing.T) {
			if got := c.state.String(); got != c.want {
				t.Errorf("JobState(%d).String() = %q, want %q", c.state, got, c.want)
			}
		})
	}
}
