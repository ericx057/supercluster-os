package faultinjection

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeConnection struct {
	id     string
	closed atomic.Bool
}

func (c *fakeConnection) ID() string { return c.id }
func (c *fakeConnection) Close() error {
	c.closed.Store(true)
	return nil
}

type fakeAdapter struct {
	id      core.AdapterID
	version string

	connectCalls atomic.Int64
	queryCalls   atomic.Int64
	mutateCalls  atomic.Int64
	closeCalls   atomic.Int64
	pingCalls    atomic.Int64
	healthCalls  atomic.Int64
	introCalls   atomic.Int64
	streamCalls  atomic.Int64
	txCalls      atomic.Int64
	subCalls     atomic.Int64

	queryReturnErr error

	queryDelay time.Duration

	queryHonorsCtx bool
}

func newFakeAdapter(id core.AdapterID) *fakeAdapter {
	return &fakeAdapter{id: id, version: "v-fake-0.1"}
}

func (a *fakeAdapter) ID() core.AdapterID { return a.id }
func (a *fakeAdapter) Version() string    { return a.version }
func (a *fakeAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}

func (a *fakeAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	a.connectCalls.Add(1)
	return &fakeConnection{id: "fake-conn-1"}, nil
}

func (a *fakeAdapter) Ping(ctx context.Context, conn core.Connection) error {
	a.pingCalls.Add(1)
	return nil
}

func (a *fakeAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	a.healthCalls.Add(1)
	return core.Health{Status: core.HealthHealthy}, nil
}

func (a *fakeAdapter) Close(conn core.Connection) error {
	a.closeCalls.Add(1)
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (a *fakeAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	a.introCalls.Add(1)
	return core.Schema{AdapterID: a.id, AdapterVersion: a.version}, nil
}

func (a *fakeAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	a.queryCalls.Add(1)
	if a.queryDelay > 0 {
		select {
		case <-time.After(a.queryDelay):
		case <-ctx.Done():
			if a.queryHonorsCtx {
				return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
			}
		}
	}
	if a.queryHonorsCtx {
		if err := ctx.Err(); err != nil {
			return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
		}
	}
	if a.queryReturnErr != nil {
		return core.Result{}, a.queryReturnErr
	}
	return core.Result{AdapterID: a.id, AdapterVersion: a.version, RowCount: 1}, nil
}

func (a *fakeAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	a.mutateCalls.Add(1)
	return core.Result{AdapterID: a.id, AdapterVersion: a.version, RowCount: 1}, nil
}

func (a *fakeAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	a.streamCalls.Add(1)
	return nil, core.New(core.FEATURE_DISABLED, "stream")
}

func (a *fakeAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	a.txCalls.Add(1)
	return core.New(core.FEATURE_DISABLED, "tx")
}

func (a *fakeAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	a.subCalls.Add(1)
	return nil, core.New(core.FEATURE_DISABLED, "sub")
}

func TestWrap_PanicsOnNilAdapter(t *testing.T) {
	t.Parallel()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("Wrap(nil, h) did not panic")
		}
		if got := fmt.Sprint(r); got != "faultinjection: nil adapter" {
			t.Fatalf("Wrap(nil, h) panic = %q, want %q", got, "faultinjection: nil adapter")
		}
	}()
	_ = Wrap(nil, NewHarness())
}

func TestWrap_PanicsOnNilHarness(t *testing.T) {
	t.Parallel()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("Wrap(adapter, nil) did not panic")
		}
		if got := fmt.Sprint(r); got != "faultinjection: nil harness" {
			t.Fatalf("Wrap(adapter, nil) panic = %q, want %q", got, "faultinjection: nil harness")
		}
	}()
	_ = Wrap(newFakeAdapter("fake"), nil)
}

func TestWrap_PassThroughWithNoInjectors(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	w := Wrap(inner, NewHarness())

	ctx := context.Background()
	conn, err := w.Connect(ctx, core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect err = %v, want nil", err)
	}
	if inner.connectCalls.Load() != 1 {
		t.Fatalf("inner.connectCalls = %d, want 1", inner.connectCalls.Load())
	}
	_, err = w.Query(ctx, conn, core.Query{Source: "s1", Target: "users"})
	if err != nil {
		t.Fatalf("Query err = %v, want nil", err)
	}
	if inner.queryCalls.Load() != 1 {
		t.Fatalf("inner.queryCalls = %d, want 1", inner.queryCalls.Load())
	}
}

func TestWrap_ConnectError_PreSeamShortCircuit(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamConnect, Injector{
		Action:  ActionError,
		Code:    core.SOURCE_UNAVAILABLE,
		Message: "fault_connect",
		Times:   1,
	})
	w := Wrap(inner, h)

	conn, err := w.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	if conn != nil {
		t.Fatalf("Connect conn = %v, want nil", conn)
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Connect err = %v, want *core.Error", err)
	}
	if cerr.Code != core.SOURCE_UNAVAILABLE || cerr.Message != "fault_connect" {
		t.Fatalf("Connect err = %v, want code=SOURCE_UNAVAILABLE message=fault_connect", cerr)
	}
	if inner.connectCalls.Load() != 0 {
		t.Fatalf("inner.connectCalls = %d, want 0 (pre-seam must skip inner)", inner.connectCalls.Load())
	}
}

func TestWrap_QueryStartError_PreSeamShortCircuit(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action:  ActionError,
		Code:    core.PERMISSION_DENIED,
		Message: "fault_start",
		Times:   1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Query(context.Background(), conn, core.Query{Target: "users"})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Query err = %v, want *core.Error", err)
	}
	if cerr.Code != core.PERMISSION_DENIED {
		t.Fatalf("Query err code = %v, want PERMISSION_DENIED", cerr.Code)
	}
	if inner.queryCalls.Load() != 0 {
		t.Fatalf("inner.queryCalls = %d, want 0 (pre-seam must skip inner)", inner.queryCalls.Load())
	}
}

func TestWrap_QueryEndError_PostSeamReplacement(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamQueryEnd, Injector{
		Action:  ActionError,
		Code:    core.RESULT_TOO_LARGE,
		Message: "fault_end",
		Times:   1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Query(context.Background(), conn, core.Query{Target: "users"})
	if inner.queryCalls.Load() != 1 {
		t.Fatalf("inner.queryCalls = %d, want 1 (post-seam must reach inner)", inner.queryCalls.Load())
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Query err = %v, want *core.Error", err)
	}
	if cerr.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("Query err code = %v, want RESULT_TOO_LARGE", cerr.Code)
	}
}

func TestWrap_PanicAtQueryStart(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{Action: ActionPanic, Times: 1})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = w.Query(context.Background(), conn, core.Query{Target: "users"})
	}()
	if recovered == nil {
		t.Fatal("Wrap(...).Query did not panic on ActionPanic")
	}
	got := fmt.Sprint(recovered)
	if got != "faultinjection_panic" {
		t.Fatalf("recovered = %q, want %q (static string sentinel only)", got, "faultinjection_panic")
	}
	if inner.queryCalls.Load() != 0 {
		t.Fatalf("inner.queryCalls = %d, want 0 (panic must skip inner)", inner.queryCalls.Load())
	}
}

func TestWrap_DelayAtQueryStart(t *testing.T) {
	t.Parallel()
	const delay = 25 * time.Millisecond
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action: ActionDelay,
		Delay:  delay,
		Times:  1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	start := time.Now()
	_, err := w.Query(context.Background(), conn, core.Query{Target: "users"})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Query err = %v, want nil", err)
	}
	if elapsed < delay-5*time.Millisecond {
		t.Fatalf("elapsed = %v, want >= %v", elapsed, delay-5*time.Millisecond)
	}
	if inner.queryCalls.Load() != 1 {
		t.Fatalf("inner.queryCalls = %d, want 1 (delay still proceeds)", inner.queryCalls.Load())
	}
}

func TestWrap_CancelAtQueryStart_HonoringAdapter(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	inner.queryHonorsCtx = true
	inner.queryDelay = 50 * time.Millisecond
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{Action: ActionCancel, Times: 1})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Query(context.Background(), conn, core.Query{Target: "users"})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Query err = %v, want *core.Error", err)
	}
	if cerr.Code != core.QUERY_TIMEOUT {
		t.Fatalf("Query err code = %v, want QUERY_TIMEOUT", cerr.Code)
	}
}

func TestWrap_CancelAtQueryStart_IgnoringAdapter(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	inner.queryHonorsCtx = false
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{Action: ActionCancel, Times: 1})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Query(context.Background(), conn, core.Query{Target: "users"})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Query err = %v, want *core.Error (cancel post-process)", err)
	}
	if cerr.Code != core.QUERY_TIMEOUT {
		t.Fatalf("Query err code = %v, want QUERY_TIMEOUT", cerr.Code)
	}
	if cerr.Message != "fault_cancel" {
		t.Fatalf("Query err message = %q, want %q", cerr.Message, "fault_cancel")
	}
}

func TestWrap_CancellationSeam_FiresOnce(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	inner.queryHonorsCtx = true
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{Action: ActionCancel, Times: 1})
	h.Register(SeamCancellation, Injector{
		Action:  ActionError,
		Code:    core.QUERY_TIMEOUT,
		Message: "cancellation_seam_fired",
		Times:   1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Query(context.Background(), conn, core.Query{Target: "users"})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Query err = %v, want *core.Error from cancellation seam", err)
	}
	if cerr.Message != "cancellation_seam_fired" {
		t.Fatalf("Query err message = %q, want %q", cerr.Message, "cancellation_seam_fired")
	}
}

func TestWrap_CloseError(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamClose, Injector{
		Action:  ActionError,
		Code:    core.INTERNAL_ERROR,
		Message: "fault_close",
		Times:   1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	err := w.Close(conn)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Close err = %v, want *core.Error", err)
	}
	if cerr.Code != core.INTERNAL_ERROR || cerr.Message != "fault_close" {
		t.Fatalf("Close err = %v, want INTERNAL_ERROR/fault_close", cerr)
	}
	if inner.closeCalls.Load() != 0 {
		t.Fatalf("inner.closeCalls = %d, want 0 (pre-seam must skip inner)", inner.closeCalls.Load())
	}
}

func TestWrap_MutateStartError(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action:  ActionError,
		Code:    core.PERMISSION_DENIED,
		Message: "fault_mutate_start",
		Times:   1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Mutate(context.Background(), conn, core.Mutation{
		Target:         "users",
		Verb:           core.MutationVerbInsert,
		IdempotencyKey: "k1",
	})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Mutate err = %v, want *core.Error", err)
	}
	if cerr.Code != core.PERMISSION_DENIED {
		t.Fatalf("Mutate err code = %v, want PERMISSION_DENIED", cerr.Code)
	}
	if inner.mutateCalls.Load() != 0 {
		t.Fatalf("inner.mutateCalls = %d, want 0 (pre-seam must skip inner)", inner.mutateCalls.Load())
	}
}

func TestWrap_MutateEndError(t *testing.T) {
	t.Parallel()
	inner := newFakeAdapter("fake")
	h := NewHarness()
	h.Register(SeamQueryEnd, Injector{
		Action:  ActionError,
		Code:    core.INTERNAL_ERROR,
		Message: "fault_mutate_end",
		Times:   1,
	})
	w := Wrap(inner, h)
	conn, _ := newFakeAdapter("fake").Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})

	_, err := w.Mutate(context.Background(), conn, core.Mutation{
		Target:         "users",
		Verb:           core.MutationVerbInsert,
		IdempotencyKey: "k2",
	})
	if inner.mutateCalls.Load() != 1 {
		t.Fatalf("inner.mutateCalls = %d, want 1 (post-seam must reach inner)", inner.mutateCalls.Load())
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Mutate err = %v, want *core.Error", err)
	}
	if cerr.Code != core.INTERNAL_ERROR || cerr.Message != "fault_mutate_end" {
		t.Fatalf("Mutate err = %v, want INTERNAL_ERROR/fault_mutate_end", cerr)
	}
}
