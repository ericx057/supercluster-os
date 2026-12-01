package faultinjection

import (
	"context"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Static by design: recover() exposes the raw value, so it must never embed
// caller data.
const panicSentinel = "faultinjection_panic"

const faultCancelMessage = "fault_cancel"

// Wrap panics on nil arguments. With an empty Harness the result behaves
// exactly like adapter.
func Wrap(adapter core.Adapter, h *Harness) core.Adapter {
	if adapter == nil {
		panic("faultinjection: nil adapter")
	}
	if h == nil {
		panic("faultinjection: nil harness")
	}
	return &wrappedAdapter{inner: adapter, harness: h}
}

type wrappedAdapter struct {
	inner   core.Adapter
	harness *Harness
}

func connID(conn core.Connection) string {
	if conn == nil {
		return ""
	}
	return conn.ID()
}

func (a *wrappedAdapter) ID() core.AdapterID { return a.inner.ID() }

func (a *wrappedAdapter) Version() string { return a.inner.Version() }

func (a *wrappedAdapter) Capabilities() core.Capabilities {
	return a.inner.Capabilities()
}

// ActionCancel cancels a derived ctx; the inner result is returned as-is.
func (a *wrappedAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	info := SeamInfo{
		Point:     SeamConnect,
		AdapterID: a.inner.ID(),
		Operation: "connect",
	}
	action, err := a.harness.Fire(ctx, SeamConnect, info)
	switch action {
	case ActionError:
		return nil, err
	case ActionPanic:
		panic(panicSentinel)
	case ActionCancel:
		callCtx, cancel := context.WithCancel(ctx)
		cancel()
		return a.inner.Connect(callCtx, cfg)
	}
	return a.inner.Connect(ctx, cfg)
}

func (a *wrappedAdapter) Ping(ctx context.Context, conn core.Connection) error {
	return a.inner.Ping(ctx, conn)
}

func (a *wrappedAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return a.inner.HealthCheck(ctx, conn)
}

// Close takes no ctx, so ActionCancel acts as a pass.
func (a *wrappedAdapter) Close(conn core.Connection) error {
	info := SeamInfo{
		Point:        SeamClose,
		AdapterID:    a.inner.ID(),
		ConnectionID: connID(conn),
		Operation:    "close",
	}
	action, err := a.harness.Fire(context.Background(), SeamClose, info)
	switch action {
	case ActionError:
		return err
	case ActionPanic:
		panic(panicSentinel)
	}
	return a.inner.Close(conn)
}

func (a *wrappedAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return a.inner.Introspect(ctx, conn)
}

func (a *wrappedAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return a.runOp(ctx, conn, "query", q.Target, func(callCtx context.Context) (core.Result, error) {
		return a.inner.Query(callCtx, conn, q)
	})
}

func (a *wrappedAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return a.runOp(ctx, conn, "mutate", m.Target, func(callCtx context.Context) (core.Result, error) {
		return a.inner.Mutate(callCtx, conn, m)
	})
}

func (a *wrappedAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return a.inner.Stream(ctx, conn, q)
}

func (a *wrappedAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return a.inner.Transaction(ctx, conn, fn)
}

func (a *wrappedAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return a.inner.Subscribe(ctx, conn, sub)
}

// runOp fires SeamQueryStart, runs invoke with a Midpoint-capable ctx, fires
// SeamCancellation at most once if that ctx ends, then fires SeamQueryEnd,
// whose ActionError replaces the result.
func (a *wrappedAdapter) runOp(
	ctx context.Context,
	conn core.Connection,
	op string,
	target string,
	invoke func(ctx context.Context) (core.Result, error),
) (core.Result, error) {
	info := SeamInfo{
		AdapterID:    a.inner.ID(),
		ConnectionID: connID(conn),
		Operation:    op,
		Target:       target,
	}

	info.Point = SeamQueryStart
	startAction, startErr := a.harness.Fire(ctx, SeamQueryStart, info)
	switch startAction {
	case ActionError:
		return core.Result{}, startErr
	case ActionPanic:
		panic(panicSentinel)
	}

	callCtx, cancel := context.WithCancel(WithHarness(ctx, a.harness))
	defer cancel()

	// Injected cancel: fire SeamCancellation synchronously so it lands exactly once
	// before runOp returns.
	var cancelAction Action
	var cancelErr error
	if startAction == ActionCancel {
		cancel()
		cancelInfo := info
		cancelInfo.Point = SeamCancellation
		cancelAction, cancelErr = a.harness.Fire(callCtx, SeamCancellation, cancelInfo)
	}

	done := make(chan struct{})
	watcherDone := make(chan struct{})
	var stopOnce sync.Once
	stopWatcher := func() {
		stopOnce.Do(func() {
			close(done)
			<-watcherDone
		})
	}
	go func() {
		defer close(watcherDone)
		if startAction == ActionCancel {
			<-done
			return
		}
		select {
		case <-callCtx.Done():
			cancelInfo := info
			cancelInfo.Point = SeamCancellation
			cancelAction, cancelErr = a.harness.Fire(callCtx, SeamCancellation, cancelInfo)
		case <-done:
		}
	}()
	defer stopWatcher()

	result, innerErr := invoke(callCtx)
	stopWatcher()

	if cancelAction == ActionPanic {
		panic(panicSentinel)
	}
	if cancelAction == ActionError && cancelErr != nil {
		return core.Result{}, cancelErr
	}

	// An adapter that ignored the injected cancel still surfaces QUERY_TIMEOUT.
	if startAction == ActionCancel && innerErr == nil {
		return core.Result{}, core.New(core.QUERY_TIMEOUT, faultCancelMessage)
	}

	info.Point = SeamQueryEnd
	endAction, endErr := a.harness.Fire(callCtx, SeamQueryEnd, info)
	switch endAction {
	case ActionError:
		return core.Result{}, endErr
	case ActionPanic:
		panic(panicSentinel)
	}
	return result, innerErr
}
