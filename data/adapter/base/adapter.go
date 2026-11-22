package base

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type BaseAdapter struct {
	adapterID string
	cfg       options

	observer Observer
	sandbox  Sandbox

	breaker *circuitBreaker
	pool    *Pool
	poison  *PoisonDetector
	errs    *ErrMap
	health  *healthState

	inflight atomic.Int32
}

const (
	defaultConnPoolSize     = 4
	defaultBreakerThreshold = 5
	defaultBreakerCooldown  = 30 * time.Second
	defaultPoisonThreshold  = 3
)

type options struct {
	observer Observer
	sandbox  Sandbox

	connPoolSize     int
	poolWait         time.Duration
	breakerThreshold int
	breakerCooldown  time.Duration
	slowThreshold    time.Duration
	poisonThreshold  int
	defaultBudget    Budget
}

type Option func(*options)

func WithObserver(o Observer) Option { return func(opts *options) { opts.observer = o } }

func WithSandbox(s Sandbox) Option { return func(opts *options) { opts.sandbox = s } }

// WithConnPoolSize sets the connection-pool size; the goroutine pool is 4x it.
func WithConnPoolSize(n int) Option {
	return func(opts *options) {
		if n > 0 {
			opts.connPoolSize = n
		}
	}
}

// WithPoolWait bounds pool admission; a longer wait returns core.RATE_LIMITED.
func WithPoolWait(d time.Duration) Option {
	return func(opts *options) {
		if d >= 0 {
			opts.poolWait = d
		}
	}
}

func WithBreakerThreshold(n int) Option {
	return func(opts *options) {
		if n > 0 {
			opts.breakerThreshold = n
		}
	}
}

func WithBreakerCooldown(d time.Duration) Option {
	return func(opts *options) {
		if d > 0 {
			opts.breakerCooldown = d
		}
	}
}

// WithSlowThreshold sets the slow-query threshold; zero disables it.
func WithSlowThreshold(d time.Duration) Option {
	return func(opts *options) {
		if d >= 0 {
			opts.slowThreshold = d
		}
	}
}

func WithPoisonThreshold(n int) Option {
	return func(opts *options) {
		if n > 0 {
			opts.poisonThreshold = n
		}
	}
}

// WithDefaultBudget applies when the caller supplies none; zero on an axis means no cap.
func WithDefaultBudget(b Budget) Option { return func(opts *options) { opts.defaultBudget = b } }

// NewBaseAdapter requires WithObserver and WithSandbox.
func NewBaseAdapter(adapterID string, opts ...Option) (*BaseAdapter, error) {
	if adapterID == "" {
		return nil, fmt.Errorf("base: NewBaseAdapter requires non-empty adapter id")
	}
	o := options{
		connPoolSize:     defaultConnPoolSize,
		poolWait:         time.Second,
		breakerThreshold: defaultBreakerThreshold,
		breakerCooldown:  defaultBreakerCooldown,
		slowThreshold:    0,
		poisonThreshold:  defaultPoisonThreshold,
	}
	for _, opt := range opts {
		opt(&o)
	}
	if o.observer == nil {
		return nil, fmt.Errorf("base: NewBaseAdapter %q requires WithObserver", adapterID)
	}
	if o.sandbox == nil {
		return nil, fmt.Errorf("base: NewBaseAdapter %q requires WithSandbox", adapterID)
	}
	a := &BaseAdapter{
		adapterID: adapterID,
		cfg:       o,
		observer:  o.observer,
		sandbox:   o.sandbox,
		breaker: newCircuitBreaker(breakerConfig{
			threshold: o.breakerThreshold,
			cooldown:  o.breakerCooldown,
		}),
		pool:   NewPool(o.connPoolSize, o.poolWait),
		poison: NewPoisonDetector(o.poisonThreshold),
		errs:   NewErrMap(),
		health: newHealthState(o.connPoolSize),
	}
	return a, nil
}

func (a *BaseAdapter) AdapterID() string { return a.adapterID }

func (a *BaseAdapter) ErrMap() *ErrMap { return a.errs }

func (a *BaseAdapter) Poison() *PoisonDetector { return a.poison }

func (a *BaseAdapter) Pool() *Pool { return a.pool }

func (a *BaseAdapter) SetDetail(d map[string]string) { a.health.setDetail(d) }

func (a *BaseAdapter) HealthSnapshot() core.Health {
	bs := a.breaker.snapshot()
	used := int(a.inflight.Load())
	poisoned := a.poison.Poisoned()
	return a.health.snapshot(used, bs, poisoned)
}

func (a *BaseAdapter) WrapQuery(
	ctx context.Context,
	q core.Query,
	fn func(ctx context.Context) (core.Result, error),
) (core.Result, error) {
	attrs := map[string]string{
		"adapter_id":  a.adapterID,
		"operation":   q.Operation.String(),
		"target":      q.Target,
		"source":      q.Source,
		"value_count": strconv.Itoa(len(q.Filter.Root.Values)),
	}
	return a.runWrapped(ctx, q.Operation.String(), q.Source, attrs, q.Deadline, func(ctx context.Context) (core.Result, error) {
		return fn(ctx)
	})
}

func (a *BaseAdapter) WrapMutate(
	ctx context.Context,
	m core.Mutation,
	fn func(ctx context.Context) (core.Result, error),
) (core.Result, error) {
	attrs := map[string]string{
		"adapter_id":      a.adapterID,
		"operation":       m.Verb.String(),
		"target":          m.Target,
		"source":          m.Source,
		"idempotency_key": m.IdempotencyKey,
		"value_count":     strconv.Itoa(len(m.Record)),
	}
	return a.runWrapped(ctx, m.Verb.String(), m.Source, attrs, m.Deadline, func(ctx context.Context) (core.Result, error) {
		return fn(ctx)
	})
}

// The HALF_OPEN probe slot is taken before the pool slot so pool waiters never starve a probe.
func (a *BaseAdapter) runWrapped(
	ctx context.Context,
	opName string,
	source string,
	attrs map[string]string,
	_ time.Duration,
	fn func(ctx context.Context) (core.Result, error),
) (core.Result, error) {
	allowed, isProbe := a.breaker.allow()
	if !allowed {
		err := core.New(core.SOURCE_UNAVAILABLE, "circuit_open")
		a.emitOpStart(ctx, opName, source, attrs)
		a.emitOpEnd(ctx, opName, source, attrs, 0, err)
		return core.Result{}, err
	}

	ctx, span := a.observer.StartSpan(ctx, "adapter."+opName, attrs)
	defer span.Close()
	a.emitOpStart(ctx, opName, source, attrs)

	a.inflight.Add(1)
	defer a.inflight.Add(-1)

	type result struct {
		out core.Result
		err error
		dur time.Duration
	}
	resCh := make(chan result, 1)
	submitErr := a.pool.Submit(ctx, func() {
		start := time.Now()
		out, err := a.runInSandbox(ctx, fn)
		resCh <- result{out: out, err: err, dur: time.Since(start)}
	})
	if submitErr != nil {
		a.breaker.recordFailure(isProbe, false)
		a.emitOpEnd(ctx, opName, source, attrs, 0, submitErr)
		return core.Result{}, submitErr
	}

	var r result
	select {
	case r = <-resCh:
	case <-ctx.Done():
		// The worker still owns the pool slot; it completes and drains the buffered resCh.
		a.breaker.recordFailure(isProbe, false)
		err := core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		a.emitOpEnd(ctx, opName, source, attrs, 0, err)
		return core.Result{}, err
	}

	if r.err != nil {
		wrapped := a.errs.WrapTranslate(r.err)
		counts := failureCounts(wrapped.Code)
		a.breaker.recordFailure(isProbe, counts)
		a.emitSlowIfNeeded(ctx, opName, source, attrs, r.dur)
		a.emitOpEnd(ctx, opName, source, attrs, r.dur, wrapped)
		return core.Result{}, wrapped
	}

	a.breaker.recordSuccess(isProbe)
	a.health.latency.observe(r.dur)
	a.health.recordSuccess(time.Now())
	a.emitSlowIfNeeded(ctx, opName, source, attrs, r.dur)
	a.emitOpEnd(ctx, opName, source, attrs, r.dur, nil)
	return r.out, nil
}

func (a *BaseAdapter) runInSandbox(
	ctx context.Context,
	fn func(ctx context.Context) (core.Result, error),
) (out core.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			// Do not re-panic: that would crash the replica through the dispatcher's pool.
			err = core.Wrap(core.INTERNAL_ERROR, fmt.Errorf("panic: %v", r))
		}
	}()
	sandboxErr := a.sandbox.Run(ctx, a.cfg.defaultBudget, func(ctx context.Context) error {
		var innerErr error
		out, innerErr = fn(ctx)
		return innerErr
	})
	if sandboxErr != nil {
		if errors.Is(sandboxErr, ErrBudgetExceeded) {
			err = core.Wrap(core.ADAPTER_BUDGET_EXCEEDED, sandboxErr)
			return
		}
		err = sandboxErr
		return
	}
	return
}

func (a *BaseAdapter) emitOpStart(ctx context.Context, op, source string, attrs map[string]string) {
	a.observer.RecordOp(ctx, OpInfo{
		Phase:     OpPhaseStart,
		AdapterID: a.adapterID,
		Operation: op,
		Source:    source,
		Attrs:     attrs,
	})
}

func (a *BaseAdapter) emitOpEnd(ctx context.Context, op, source string, attrs map[string]string, dur time.Duration, err error) {
	code := core.OK
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) {
			code = ce.Code
		} else {
			code = core.INTERNAL_ERROR
		}
	}
	a.observer.RecordOp(ctx, OpInfo{
		Phase:     OpPhaseEnd,
		AdapterID: a.adapterID,
		Operation: op,
		Source:    source,
		Duration:  dur,
		Code:      code,
		Attrs:     attrs,
	})
}

func (a *BaseAdapter) emitSlowIfNeeded(ctx context.Context, op, source string, attrs map[string]string, dur time.Duration) {
	emitSlowQuery(ctx, a.observer, a.cfg.slowThreshold, dur, op, attrs["target"], source, a.adapterID)
}

func failureCounts(code core.ErrorCode) bool {
	switch code {
	case core.SOURCE_UNAVAILABLE, core.QUERY_TIMEOUT, core.RATE_LIMITED, core.INTERNAL_ERROR:
		return true
	default:
		return false
	}
}

func (a *BaseAdapter) WrapConnect(
	ctx context.Context,
	source string,
	fn func(ctx context.Context) error,
) error {
	return a.runLifecycleErr(ctx, "connect", source, false, fn)
}

func (a *BaseAdapter) WrapPing(
	ctx context.Context,
	source string,
	fn func(ctx context.Context) error,
) error {
	return a.runLifecycleErr(ctx, "ping", source, true, fn)
}

// observeLatency: Ping feeds the EWMA, Connect does not (connect latency is not op latency).
func (a *BaseAdapter) runLifecycleErr(
	ctx context.Context,
	opName, source string,
	observeLatency bool,
	fn func(ctx context.Context) error,
) error {
	attrs := map[string]string{
		"adapter_id": a.adapterID,
		"operation":  opName,
		"source":     source,
	}
	allowed, isProbe := a.breaker.allow()
	if !allowed {
		err := core.New(core.SOURCE_UNAVAILABLE, "circuit_open")
		a.emitOpStart(ctx, opName, source, attrs)
		a.emitOpEnd(ctx, opName, source, attrs, 0, err)
		return err
	}
	ctx, span := a.observer.StartSpan(ctx, "adapter."+opName, attrs)
	defer span.Close()
	a.emitOpStart(ctx, opName, source, attrs)

	a.inflight.Add(1)
	defer a.inflight.Add(-1)

	type result struct {
		err error
		dur time.Duration
	}
	resCh := make(chan result, 1)
	submitErr := a.pool.Submit(ctx, func() {
		start := time.Now()
		_, err := a.runInSandbox(ctx, func(ctx context.Context) (core.Result, error) {
			return core.Result{}, fn(ctx)
		})
		resCh <- result{err: err, dur: time.Since(start)}
	})
	if submitErr != nil {
		a.breaker.recordFailure(isProbe, false)
		a.emitOpEnd(ctx, opName, source, attrs, 0, submitErr)
		return submitErr
	}
	var r result
	select {
	case r = <-resCh:
	case <-ctx.Done():
		a.breaker.recordFailure(isProbe, false)
		err := core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		a.emitOpEnd(ctx, opName, source, attrs, 0, err)
		return err
	}
	if r.err != nil {
		wrapped := a.errs.WrapTranslate(r.err)
		a.breaker.recordFailure(isProbe, failureCounts(wrapped.Code))
		a.emitSlowIfNeeded(ctx, opName, source, attrs, r.dur)
		a.emitOpEnd(ctx, opName, source, attrs, r.dur, wrapped)
		return wrapped
	}
	a.breaker.recordSuccess(isProbe)
	if observeLatency {
		a.health.latency.observe(r.dur)
	}
	a.health.recordSuccess(time.Now())
	a.emitSlowIfNeeded(ctx, opName, source, attrs, r.dur)
	a.emitOpEnd(ctx, opName, source, attrs, r.dur, nil)
	return nil
}

// WrapHealthCheck never consults or counts toward the breaker, so a flaky probe cannot
// close the source. A (nil, nil) result falls back to HealthSnapshot.
func (a *BaseAdapter) WrapHealthCheck(
	ctx context.Context,
	source string,
	fn func(ctx context.Context) (*core.Health, error),
) (*core.Health, error) {
	attrs := map[string]string{
		"adapter_id": a.adapterID,
		"operation":  "health_check",
		"source":     source,
	}
	ctx, span := a.observer.StartSpan(ctx, "adapter.health_check", attrs)
	defer span.Close()
	a.emitOpStart(ctx, "health_check", source, attrs)

	a.inflight.Add(1)
	defer a.inflight.Add(-1)

	type result struct {
		h   *core.Health
		err error
		dur time.Duration
	}
	resCh := make(chan result, 1)
	submitErr := a.pool.Submit(ctx, func() {
		start := time.Now()
		h, err := a.runHealthInSandbox(ctx, fn)
		resCh <- result{h: h, err: err, dur: time.Since(start)}
	})
	if submitErr != nil {
		a.emitOpEnd(ctx, "health_check", source, attrs, 0, submitErr)
		return nil, submitErr
	}
	var r result
	select {
	case r = <-resCh:
	case <-ctx.Done():
		err := core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		a.emitOpEnd(ctx, "health_check", source, attrs, 0, err)
		return nil, err
	}
	if r.err != nil {
		wrapped := a.errs.WrapTranslate(r.err)
		a.emitSlowIfNeeded(ctx, "health_check", source, attrs, r.dur)
		a.emitOpEnd(ctx, "health_check", source, attrs, r.dur, wrapped)
		return nil, wrapped
	}
	if r.h == nil {
		composed := a.HealthSnapshot()
		r.h = &composed
	}
	a.emitSlowIfNeeded(ctx, "health_check", source, attrs, r.dur)
	a.emitOpEnd(ctx, "health_check", source, attrs, r.dur, nil)
	return r.h, nil
}

func (a *BaseAdapter) runHealthInSandbox(
	ctx context.Context,
	fn func(ctx context.Context) (*core.Health, error),
) (h *core.Health, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = core.Wrap(core.INTERNAL_ERROR, fmt.Errorf("panic: %v", r))
		}
	}()
	sandboxErr := a.sandbox.Run(ctx, a.cfg.defaultBudget, func(ctx context.Context) error {
		var innerErr error
		h, innerErr = fn(ctx)
		return innerErr
	})
	if sandboxErr != nil {
		if errors.Is(sandboxErr, ErrBudgetExceeded) {
			err = core.Wrap(core.ADAPTER_BUDGET_EXCEEDED, sandboxErr)
			return
		}
		err = sandboxErr
		return
	}
	return
}
