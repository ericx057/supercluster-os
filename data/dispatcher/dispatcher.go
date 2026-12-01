package dispatcher

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
)

type Clock func() time.Time

type EventIDGen func() string

const DefaultMaxAdapterRetries = 5

type Option func(*Dispatcher)

func WithClock(c Clock) Option {
	return func(d *Dispatcher) {
		d.clock = c
	}
}

func WithEventIDGen(g EventIDGen) Option {
	return func(d *Dispatcher) {
		d.eventID = g
	}
}

func WithDeadLetter(dl DeadLetter) Option {
	return func(d *Dispatcher) {
		d.deadLetter = dl
	}
}

type Dispatcher struct {
	audit       audit.Writer
	identity    IdentityVerifier
	loadShedder LoadShedder
	resolver    SourceResolver
	outbox      Outbox
	idempotency IdempotencyRegistry
	deadLetter  DeadLetter
	inflight    dispatchFlight

	clock      Clock
	eventID    EventIDGen
	maxRetries int

	defaultIDSeq atomic.Int64
}

func NewDispatcher(
	auditWriter audit.Writer,
	identity IdentityVerifier,
	loadShedder LoadShedder,
	resolver SourceResolver,
	outbox Outbox,
	idempotency IdempotencyRegistry,
	opts ...Option,
) (*Dispatcher, error) {
	if auditWriter == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dispatcher: nil audit.Writer")
	}
	if identity == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dispatcher: nil IdentityVerifier")
	}
	if loadShedder == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dispatcher: nil LoadShedder")
	}
	if resolver == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dispatcher: nil SourceResolver")
	}
	if outbox == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dispatcher: nil Outbox")
	}
	if idempotency == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dispatcher: nil IdempotencyRegistry")
	}
	d := &Dispatcher{
		audit:       auditWriter,
		identity:    identity,
		loadShedder: loadShedder,
		resolver:    resolver,
		outbox:      outbox,
		idempotency: idempotency,
		deadLetter:  NewInMemoryDeadLetter(),
		clock:       time.Now,
		maxRetries:  DefaultMaxAdapterRetries,
	}
	for _, opt := range opts {
		opt(d)
	}
	if d.eventID == nil {
		d.eventID = d.defaultEventID
	}
	return d, nil
}

func (d *Dispatcher) defaultEventID() string {
	return "ev-" + strconv.FormatInt(d.defaultIDSeq.Add(1), 10)
}

func (d *Dispatcher) DeadLetter() DeadLetter {
	return d.deadLetter
}

func (d *Dispatcher) preflight(ctx context.Context, req Request) error {
	if err := req.Validate(); err != nil {
		d.emitDenied(ctx, req, codeOf(err, core.INVALID_QUERY), "")
		return err
	}
	if err := ctx.Err(); err != nil {
		d.emitDenied(ctx, req, core.QUERY_TIMEOUT, "")
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if err := d.identity.Verify(ctx, req.Tenant, req.Principal); err != nil {
		d.emitDenied(ctx, req, codeOf(err, core.PERMISSION_DENIED), "")
		return err
	}
	if err := d.loadShedder.Allow(ctx, req.OperationName()); err != nil {
		d.emitDenied(ctx, req, codeOf(err, core.RATE_LIMITED), "")
		return err
	}
	return nil
}

func (d *Dispatcher) openIntent(ctx context.Context, req Request) (ResolvedSource, IntentRecord, audit.DataIntentEvent, error) {
	intent, err := d.outbox.Put(ctx, IntentRecord{
		Tenant:    req.Tenant,
		Operation: req.OperationName(),
		SourceID:  req.SourceID,
		QueryHash: req.Hash(),
	})
	if err != nil {
		d.emitDenied(ctx, req, core.INTERNAL_ERROR, "")
		return ResolvedSource{}, IntentRecord{}, audit.DataIntentEvent{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	src, resolveErr := d.resolver.Resolve(ctx, req.Tenant, req.SourceID)
	if resolveErr != nil {
		_, failureErr := d.recordResolveFailure(ctx, req, intent, resolveErr)
		return ResolvedSource{}, intent, audit.DataIntentEvent{}, failureErr
	}
	intentEvent := d.newIntentEvent(req, src.Adapter)
	if err := d.audit.WriteIntent(ctx, intentEvent); err != nil {
		_ = d.outbox.Mark(ctx, intent.IntentID, StatusFailed)
		return ResolvedSource{}, intent, intentEvent, core.Wrap(core.INTERNAL_ERROR, err)
	}
	if err := d.outbox.Mark(ctx, intent.IntentID, StatusCommitted); err != nil {
		return ResolvedSource{}, intent, intentEvent, core.Wrap(core.INTERNAL_ERROR, err)
	}
	return src, intent, intentEvent, nil
}

func (d *Dispatcher) Dispatch(ctx context.Context, req Request) (core.Result, error) {
	if err := d.preflight(ctx, req); err != nil {
		return core.Result{}, err
	}

	cached, ok, err := d.idempotency.Lookup(ctx, req.Tenant, req.IdempotencyKey)
	if err != nil {
		d.emitDenied(ctx, req, core.SOURCE_UNAVAILABLE, "")
		return core.Result{}, core.Wrap(core.SOURCE_UNAVAILABLE, err)
	}
	if ok {
		return d.replayCached(ctx, req, cached)
	}

	execute := func() (core.Result, error) {
		if cached, ok, err := d.idempotency.Lookup(ctx, req.Tenant, req.IdempotencyKey); err != nil {
			d.emitDenied(ctx, req, core.SOURCE_UNAVAILABLE, "")
			return core.Result{}, core.Wrap(core.SOURCE_UNAVAILABLE, err)
		} else if ok {
			return d.replayCached(ctx, req, cached)
		}
		release, replay, err := d.reserveMutation(ctx, req)
		if err != nil {
			return core.Result{}, err
		}
		if replay != nil {
			return d.replayCached(ctx, req, *replay)
		}

		src, intent, intentEvent, err := d.openIntent(ctx, req)
		if err != nil {
			release()
			return core.Result{}, err
		}

		start := d.clock()
		result, adapterErr := d.invokeWithRetry(ctx, intent.IntentID, src, req)
		latency := d.clock().Sub(start)

		var adapterPanic *panicCause
		if errors.As(adapterErr, &adapterPanic) {
			rec, getErr := d.outbox.Get(ctx, intent.IntentID)
			if getErr != nil {
				rec = intent
			}
			_ = d.deadLetter.Quarantine(ctx, rec, adapterErr)
			d.emitResult(ctx, req, intentEvent, src.Adapter, core.Result{}, adapterErr, latency)
			_ = d.outbox.Mark(ctx, intent.IntentID, StatusFailed)
			return core.Result{}, core.New(core.INTERNAL_ERROR, "adapter_panic")
		}

		if err := d.outbox.Mark(ctx, intent.IntentID, StatusActed); err != nil {
			return core.Result{}, core.Wrap(core.INTERNAL_ERROR, err)
		}
		d.emitResult(ctx, req, intentEvent, src.Adapter, result, adapterErr, latency)
		if adapterErr == nil {
			d.idempotency.Store(ctx, req.Tenant, req.IdempotencyKey, result)
		}
		// No release on adapter error: a late failure does not prove the write missed; the lease frees it.
		_ = d.outbox.Mark(ctx, intent.IntentID, StatusResulted)
		return result, adapterErr
	}

	// Empty keys are independent requests and must not coalesce.
	if req.IdempotencyKey == "" {
		return execute()
	}
	res, shared, err := d.inflight.do(ctx, req.Tenant+asciiUnitSeparator+req.IdempotencyKey, execute)
	// A coalesced caller ran no execute, so replay its audit pair; shared failures are already audited once.
	if shared && err == nil {
		return d.replayCached(ctx, req, res)
	}
	return res, err
}

func (d *Dispatcher) reserveMutation(ctx context.Context, req Request) (func(), *core.Result, error) {
	reserver, ok := d.idempotency.(Reserver)
	if !ok || req.Op != OpMutate || req.IdempotencyKey == "" {
		return func() {}, nil, nil
	}
	won, err := reserver.Reserve(ctx, req.Tenant, req.IdempotencyKey)
	if err != nil {
		d.emitDenied(ctx, req, core.SOURCE_UNAVAILABLE, "")
		return nil, nil, core.Wrap(core.SOURCE_UNAVAILABLE, err)
	}
	if !won {
		if cached, hit, lookupErr := d.idempotency.Lookup(ctx, req.Tenant, req.IdempotencyKey); lookupErr == nil && hit {
			return nil, &cached, nil
		}
		d.emitDenied(ctx, req, core.SOURCE_UNAVAILABLE, "")
		return nil, nil, core.New(core.SOURCE_UNAVAILABLE, reasonInDoubt)
	}
	return func() { reserver.Release(ctx, req.Tenant, req.IdempotencyKey) }, nil, nil
}

const reasonInDoubt = "dispatch_in_doubt"

func IsInDoubt(err error) bool {
	var coreErr *core.Error
	return errors.As(err, &coreErr) && coreErr.Message == reasonInDoubt
}

func (d *Dispatcher) replayCached(ctx context.Context, req Request, cached core.Result) (core.Result, error) {
	intent, err := d.outbox.Put(ctx, IntentRecord{
		Tenant:    req.Tenant,
		Operation: req.OperationName(),
		SourceID:  req.SourceID,
		QueryHash: req.Hash(),
	})
	if err != nil {
		d.emitDenied(ctx, req, core.INTERNAL_ERROR, "")
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	intentEvent := audit.DataIntentEvent{
		EventID:        d.eventID(),
		TenantID:       req.Tenant,
		PrincipalID:    req.Principal,
		SourceID:       req.SourceID,
		AdapterID:      cached.AdapterID,
		AdapterVersion: cached.AdapterVersion,
		Operation:      req.OperationName(),
		Target:         req.Target(),
		IdempotencyKey: req.IdempotencyKey,
		PolicyVersion:  req.PolicyVersion,
		QueryHash:      req.Hash(),
		Timestamp:      d.clock(),
	}
	if err := d.audit.WriteIntent(ctx, intentEvent); err != nil {
		_ = d.outbox.Mark(ctx, intent.IntentID, StatusFailed)
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	if err := d.outbox.Mark(ctx, intent.IntentID, StatusCommitted); err != nil {
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	if err := d.outbox.Mark(ctx, intent.IntentID, StatusActed); err != nil {
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	resultEvent := audit.DataResultEvent{
		EventID:        d.eventID(),
		IntentEventID:  intentEvent.EventID,
		TenantID:       req.Tenant,
		PrincipalID:    req.Principal,
		SourceID:       req.SourceID,
		AdapterID:      cached.AdapterID,
		AdapterVersion: cached.AdapterVersion,
		Operation:      req.OperationName(),
		Target:         req.Target(),
		Code:           core.OK,
		Retryable:      false,
		RowsScanned:    cached.RowCount,
		Timestamp:      d.clock(),
	}
	_ = d.audit.WriteResult(ctx, resultEvent)
	_ = d.outbox.Mark(ctx, intent.IntentID, StatusResulted)
	return cached, nil
}

func (d *Dispatcher) recordResolveFailure(
	ctx context.Context,
	req Request,
	intent IntentRecord,
	resolveErr error,
) (core.Result, error) {
	intentEvent := d.newIntentEvent(req, nil)
	if err := d.audit.WriteIntent(ctx, intentEvent); err != nil {
		_ = d.outbox.Mark(ctx, intent.IntentID, StatusFailed)
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	code := codeOf(resolveErr, core.SCHEMA_NOT_FOUND)
	resultEvent := audit.DataResultEvent{
		EventID:       d.eventID(),
		IntentEventID: intentEvent.EventID,
		TenantID:      req.Tenant,
		PrincipalID:   req.Principal,
		SourceID:      req.SourceID,
		Operation:     req.OperationName(),
		Target:        req.Target(),
		Code:          code,
		Retryable:     code.Retryable(),
		Timestamp:     d.clock(),
	}
	_ = d.audit.WriteResult(ctx, resultEvent)
	_ = d.outbox.Mark(ctx, intent.IntentID, StatusFailed)
	return core.Result{}, resolveErr
}

func (d *Dispatcher) invokeWithRetry(ctx context.Context, intentID string, src ResolvedSource, req Request) (core.Result, error) {
	var lastErr error
	budget := d.maxRetries
	if budget < 1 {
		budget = 1
	}
	for i := 0; i < budget; i++ {
		if err := ctx.Err(); err != nil {
			return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
		}
		_, _ = d.outbox.IncrementAttempts(ctx, intentID)
		result, err := d.safeInvoke(ctx, src, req)
		if err == nil {
			return result, nil
		}
		lastErr = err
		var adapterPanic *panicCause
		if errors.As(err, &adapterPanic) {
			continue
		}
		var coreErr *core.Error
		if errors.As(err, &coreErr) && coreErr.Code.Retryable() {
			continue
		}
		return core.Result{}, asCoreError(err, core.INTERNAL_ERROR)
	}
	return core.Result{}, asCoreError(lastErr, core.INTERNAL_ERROR)
}

func asCoreError(err error, fallback core.ErrorCode) error {
	if err == nil {
		return nil
	}
	var coreErr *core.Error
	if errors.As(err, &coreErr) {
		return err
	}
	return core.Wrap(fallback, err)
}

func (d *Dispatcher) safeInvoke(ctx context.Context, src ResolvedSource, req Request) (result core.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			result = core.Result{}
			err = &panicCause{value: r}
		}
	}()
	switch req.Op {
	case OpQuery:
		return src.Adapter.Query(ctx, src.Connection, *req.Query)
	case OpMutate:
		return src.Adapter.Mutate(ctx, src.Connection, *req.Mutation)
	default:
		return core.Result{}, core.New(core.INVALID_QUERY, "op_required")
	}
}

func (d *Dispatcher) newIntentEvent(req Request, adapter core.Adapter) audit.DataIntentEvent {
	ev := audit.DataIntentEvent{
		EventID:        d.eventID(),
		TenantID:       req.Tenant,
		PrincipalID:    req.Principal,
		SourceID:       req.SourceID,
		Operation:      req.OperationName(),
		Target:         req.Target(),
		IdempotencyKey: req.IdempotencyKey,
		PolicyVersion:  req.PolicyVersion,
		QueryHash:      req.Hash(),
		Timestamp:      d.clock(),
	}
	if adapter != nil {
		ev.AdapterID = adapter.ID()
		ev.AdapterVersion = adapter.Version()
	}
	return ev
}

func (d *Dispatcher) emitResult(
	ctx context.Context,
	req Request,
	intent audit.DataIntentEvent,
	adapter core.Adapter,
	result core.Result,
	adapterErr error,
	latency time.Duration,
) {
	code := core.OK
	if adapterErr != nil {
		code = codeOf(adapterErr, core.INTERNAL_ERROR)
	}
	ev := audit.DataResultEvent{
		EventID:       d.eventID(),
		IntentEventID: intent.EventID,
		TenantID:      req.Tenant,
		PrincipalID:   req.Principal,
		SourceID:      req.SourceID,
		Operation:     req.OperationName(),
		Target:        req.Target(),
		Code:          code,
		Retryable:     code.Retryable(),
		RowsScanned:   result.RowCount,
		LatencyMs:     float64(latency.Microseconds()) / 1000.0,
		Timestamp:     d.clock(),
	}
	if adapter != nil {
		ev.AdapterID = adapter.ID()
		ev.AdapterVersion = adapter.Version()
	}
	_ = d.audit.WriteResult(ctx, ev)
}

func (d *Dispatcher) emitDenied(ctx context.Context, req Request, reason core.ErrorCode, ruleID string) {
	ev := audit.DataDeniedEvent{
		EventID:      d.eventID(),
		TenantID:     req.Tenant,
		PrincipalID:  req.Principal,
		SourceID:     req.SourceID,
		Operation:    req.OperationName(),
		Target:       req.Target(),
		Reason:       reason,
		PolicyRuleID: ruleID,
		Timestamp:    d.clock(),
	}
	_ = d.audit.WriteDenied(ctx, ev)
}

func codeOf(err error, fallback core.ErrorCode) core.ErrorCode {
	var coreErr *core.Error
	if errors.As(err, &coreErr) {
		return coreErr.Code
	}
	return fallback
}

type panicCause struct {
	value any
}

func (p *panicCause) Error() string {
	return "panic"
}
