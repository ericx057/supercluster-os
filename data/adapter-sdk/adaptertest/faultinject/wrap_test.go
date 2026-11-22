package faultinject_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeConn struct{ id string }

func (c *fakeConn) ID() string   { return c.id }
func (c *fakeConn) Close() error { return nil }

type fakeAdap struct {
	id           core.AdapterID
	connectCalls atomic.Int64
	queryCalls   atomic.Int64
	mutateCalls  atomic.Int64
	closeCalls   atomic.Int64

	queryErr   error
	queryDelay time.Duration
	honorCtx   bool
}

func newFake(id core.AdapterID) *fakeAdap {
	return &fakeAdap{id: id}
}

func (a *fakeAdap) ID() core.AdapterID { return a.id }
func (a *fakeAdap) Version() string    { return "v-fake-test" }
func (a *fakeAdap) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}
func (a *fakeAdap) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	a.connectCalls.Add(1)
	return &fakeConn{id: "conn-1"}, nil
}
func (a *fakeAdap) Ping(ctx context.Context, conn core.Connection) error { return nil }
func (a *fakeAdap) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return core.Health{Status: core.HealthHealthy}, nil
}
func (a *fakeAdap) Close(conn core.Connection) error {
	a.closeCalls.Add(1)
	return nil
}
func (a *fakeAdap) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{AdapterID: a.id}, nil
}
func (a *fakeAdap) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	a.queryCalls.Add(1)
	if a.queryDelay > 0 {
		select {
		case <-time.After(a.queryDelay):
		case <-ctx.Done():
			if a.honorCtx {
				return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
			}
		}
	}
	if a.honorCtx {
		if err := ctx.Err(); err != nil {
			return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
		}
	}
	if a.queryErr != nil {
		return core.Result{}, a.queryErr
	}
	return core.Result{AdapterID: a.id, RowCount: 1}, nil
}
func (a *fakeAdap) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	a.mutateCalls.Add(1)
	return core.Result{AdapterID: a.id, RowCount: 1}, nil
}
func (a *fakeAdap) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "stream")
}
func (a *fakeAdap) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "tx")
}
func (a *fakeAdap) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "sub")
}

func TestInjectTimeoutAtEverySeam(t *testing.T) {
	t.Parallel()

	conn := &fakeConn{id: "conn-timeout"}

	t.Run("SeamConnect_ActionCancel", func(t *testing.T) {
		t.Parallel()
		inner := newFake("t")
		inner.honorCtx = true
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamConnect, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.QUERY_TIMEOUT,
			Times:  1,
		})
		w := faultinject.Wrap(inner, h)
		_, err := w.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
		assertTimeout(t, err)
		if inner.connectCalls.Load() != 0 {
			t.Error("inner Connect must not be called on pre-seam error")
		}
	})

	t.Run("SeamQueryStart_ActionCancel", func(t *testing.T) {
		t.Parallel()
		inner := newFake("t")
		inner.honorCtx = true
		inner.queryDelay = 50 * time.Millisecond
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamQueryStart, faultinject.Injector{
			Action: faultinject.ActionCancel,
			Times:  1,
		})
		w := faultinject.Wrap(inner, h)
		_, err := w.Query(context.Background(), conn, core.Query{Target: "tbl"})
		assertTimeout(t, err)
	})

	t.Run("SeamQueryMid_ActionCancel", func(t *testing.T) {
		t.Parallel()
		inner := newFake("t")
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamQueryMid, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.QUERY_TIMEOUT,
			Times:  1,
		})
		w := faultinject.Wrap(inner, h)
		ctx := faultinject.WithHarness(context.Background(), h)
		action, err := faultinject.Midpoint(ctx, faultinject.SeamInfo{
			Point:     faultinject.SeamQueryMid,
			AdapterID: "t",
		})
		if action != faultinject.ActionError {
			t.Errorf("Midpoint action = %v, want ActionError", action)
		}
		assertTimeout(t, err)
		_ = w
	})

	t.Run("SeamQueryEnd_ActionError_Timeout", func(t *testing.T) {
		t.Parallel()
		inner := newFake("t")
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamQueryEnd, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.QUERY_TIMEOUT,
			Times:  1,
		})
		w := faultinject.Wrap(inner, h)
		_, err := w.Query(context.Background(), conn, core.Query{Target: "tbl"})
		assertTimeout(t, err)
		if inner.queryCalls.Load() != 1 {
			t.Error("inner Query must be called at post-seam")
		}
	})

	t.Run("SeamCancellation_ActionError_Timeout", func(t *testing.T) {
		t.Parallel()
		inner := newFake("t")
		inner.honorCtx = true
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamQueryStart, faultinject.Injector{Action: faultinject.ActionCancel, Times: 1})
		h.Register(faultinject.SeamCancellation, faultinject.Injector{
			Action:  faultinject.ActionError,
			Code:    core.QUERY_TIMEOUT,
			Message: "cancellation_timeout",
			Times:   1,
		})
		w := faultinject.Wrap(inner, h)
		_, err := w.Query(context.Background(), conn, core.Query{Target: "tbl"})
		assertTimeout(t, err)
	})

	t.Run("SeamClose_ActionError_Timeout", func(t *testing.T) {
		t.Parallel()
		inner := newFake("t")
		h := faultinject.NewHarness()
		h.Register(faultinject.SeamClose, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.QUERY_TIMEOUT,
			Times:  1,
		})
		w := faultinject.Wrap(inner, h)
		err := w.Close(conn)
		assertTimeout(t, err)
		if inner.closeCalls.Load() != 0 {
			t.Error("inner Close must not be called on pre-seam error")
		}
	})
}

func assertTimeout(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("err = nil, want QUERY_TIMEOUT error")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err = %T %v, want *core.Error", err, err)
	}
	if cerr.Code != core.QUERY_TIMEOUT {
		t.Errorf("err code = %v, want QUERY_TIMEOUT", cerr.Code)
	}
}

func TestInjectErrorAtEverySeam(t *testing.T) {
	t.Parallel()

	conn := &fakeConn{id: "conn-err"}
	codes := []core.ErrorCode{
		core.INVALID_QUERY,
		core.PERMISSION_DENIED,
		core.INTERNAL_ERROR,
	}

	for _, code := range codes {
		code := code
		t.Run("SeamConnect/"+code.String(), func(t *testing.T) {
			t.Parallel()
			inner := newFake("t")
			h := faultinject.NewHarness()
			h.Register(faultinject.SeamConnect, faultinject.Injector{
				Action: faultinject.ActionError,
				Code:   code,
				Times:  1,
			})
			w := faultinject.Wrap(inner, h)
			_, err := w.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
			assertCode(t, err, code)
		})

		t.Run("SeamQueryStart/"+code.String(), func(t *testing.T) {
			t.Parallel()
			inner := newFake("t")
			h := faultinject.NewHarness()
			h.Register(faultinject.SeamQueryStart, faultinject.Injector{
				Action: faultinject.ActionError,
				Code:   code,
				Times:  1,
			})
			w := faultinject.Wrap(inner, h)
			_, err := w.Query(context.Background(), conn, core.Query{Target: "tbl"})
			assertCode(t, err, code)
			if inner.queryCalls.Load() != 0 {
				t.Error("inner Query must not be called on pre-seam error")
			}
		})

		t.Run("SeamQueryEnd/"+code.String(), func(t *testing.T) {
			t.Parallel()
			inner := newFake("t")
			h := faultinject.NewHarness()
			h.Register(faultinject.SeamQueryEnd, faultinject.Injector{
				Action: faultinject.ActionError,
				Code:   code,
				Times:  1,
			})
			w := faultinject.Wrap(inner, h)
			_, err := w.Query(context.Background(), conn, core.Query{Target: "tbl"})
			assertCode(t, err, code)
			if inner.queryCalls.Load() != 1 {
				t.Error("inner Query must be called before post-seam")
			}
		})

		t.Run("SeamClose/"+code.String(), func(t *testing.T) {
			t.Parallel()
			inner := newFake("t")
			h := faultinject.NewHarness()
			h.Register(faultinject.SeamClose, faultinject.Injector{
				Action: faultinject.ActionError,
				Code:   code,
				Times:  1,
			})
			w := faultinject.Wrap(inner, h)
			err := w.Close(conn)
			assertCode(t, err, code)
		})
	}
}

func assertCode(t *testing.T, err error, want core.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("err = nil, want *core.Error with code %v", want)
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err = %T %v, want *core.Error", err, err)
	}
	if cerr.Code != want {
		t.Errorf("err code = %v, want %v", cerr.Code, want)
	}
}

func TestInjectSlowAtQueryMid(t *testing.T) {
	t.Parallel()

	const delay = 50 * time.Millisecond
	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryMid, faultinject.Injector{
		Action: faultinject.ActionDelay,
		Delay:  delay,
		Times:  1,
	})

	ctx := faultinject.WithHarness(context.Background(), h)
	start := time.Now()
	action, err := faultinject.Midpoint(ctx, faultinject.SeamInfo{
		Point:     faultinject.SeamQueryMid,
		AdapterID: "t",
	})
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Midpoint err = %v, want nil for ActionDelay", err)
	}
	if action != faultinject.ActionDelay {
		t.Errorf("action = %v, want ActionDelay", action)
	}
	if elapsed < delay-5*time.Millisecond {
		t.Errorf("elapsed = %v, want >= %v", elapsed, delay-5*time.Millisecond)
	}
}

func TestInjectPartialAtQueryMid(t *testing.T) {
	t.Parallel()

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryMid, faultinject.Injector{
		Action:  faultinject.ActionError,
		Code:    core.PARTIAL_RESULT,
		Message: "partial_stream",
		Times:   1,
	})

	ctx := faultinject.WithHarness(context.Background(), h)
	action, err := faultinject.Midpoint(ctx, faultinject.SeamInfo{
		Point:     faultinject.SeamQueryMid,
		AdapterID: "t",
		Operation: "query",
		Target:    "rows",
	})

	if action != faultinject.ActionError {
		t.Errorf("action = %v, want ActionError", action)
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err = %T %v, want *core.Error", err, err)
	}
	if cerr.Code != core.PARTIAL_RESULT {
		t.Errorf("err code = %v, want PARTIAL_RESULT", cerr.Code)
	}
}

func TestMidpointIsNoOpWhenNoHarnessAttached(t *testing.T) {
	t.Parallel()

	action, err := faultinject.Midpoint(context.Background(), faultinject.SeamInfo{
		Point:     faultinject.SeamQueryMid,
		AdapterID: "t",
	})
	if action != faultinject.ActionPass {
		t.Errorf("action = %v, want ActionPass (no harness in ctx)", action)
	}
	if err != nil {
		t.Errorf("err = %v, want nil (no harness in ctx)", err)
	}
}

func TestWrapPassThrough(t *testing.T) {
	t.Parallel()

	inner := newFake("passthrough")
	w := faultinject.Wrap(inner, faultinject.NewHarness())

	ctx := context.Background()
	conn, err := w.Connect(ctx, core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect err = %v, want nil", err)
	}
	if inner.connectCalls.Load() != 1 {
		t.Fatalf("inner.connectCalls = %d, want 1", inner.connectCalls.Load())
	}

	_, err = w.Query(ctx, conn, core.Query{Target: "users"})
	if err != nil {
		t.Fatalf("Query err = %v, want nil", err)
	}
	if inner.queryCalls.Load() != 1 {
		t.Fatalf("inner.queryCalls = %d, want 1", inner.queryCalls.Load())
	}
}
