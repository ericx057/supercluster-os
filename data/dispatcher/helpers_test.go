package dispatcher

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

type testDispatcher struct {
	t *testing.T

	disp     *Dispatcher
	writer   *recordingWriter
	identity IdentityVerifier
	shedder  LoadShedder
	resolver *InMemorySourceResolver
	outbox   *recordingOutbox
	idem     *InMemoryIdempotency
	deadLet  *InMemoryDeadLetter

	adapter    core.Adapter
	connection core.Connection

	clock   func() time.Time
	eventID EventIDGen
}

func newTestDispatcher(t *testing.T) *testDispatcher {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var ticks atomic.Int64
	clock := func() time.Time {
		n := ticks.Add(1)
		return base.Add(time.Duration(n) * time.Millisecond)
	}
	var seq atomic.Int64
	gen := func() string {
		return "ev-" + strconv.FormatInt(seq.Add(1), 10)
	}

	adapter := conformance.NewNoopAdapter()
	conn, err := adapter.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: adapter.ID(),
	})
	if err != nil {
		t.Fatalf("noopAdapter.Connect: %v", err)
	}

	h := &testDispatcher{
		t:          t,
		writer:     newRecordingWriter(),
		identity:   NewStubIdentityVerifier(),
		shedder:    NewNoopLoadShedder(),
		resolver:   NewInMemorySourceResolver(),
		outbox:     newRecordingOutbox(NewInMemoryOutbox().WithClock(clock)),
		idem:       NewIdempotencyRegistry(16, time.Minute).WithClock(clock),
		deadLet:    NewInMemoryDeadLetter().WithClock(clock),
		adapter:    adapter,
		connection: conn,
		clock:      clock,
		eventID:    gen,
	}
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: adapter, Connection: conn})
	h.rebuild()
	return h
}

func (h *testDispatcher) rebuild() {
	d, err := NewDispatcher(
		h.writer,
		h.identity,
		h.shedder,
		h.resolver,
		h.outbox,
		h.idem,
		WithClock(h.clock),
		WithEventIDGen(h.eventID),
		WithDeadLetter(h.deadLet),
	)
	if err != nil {
		h.t.Fatalf("NewDispatcher: %v", err)
	}
	h.disp = d
}

func (h *testDispatcher) swapIdentity(t *testing.T, v IdentityVerifier) {
	t.Helper()
	h.identity = v
	h.rebuild()
}

func (h *testDispatcher) swapLoadShedder(t *testing.T, ls LoadShedder) {
	t.Helper()
	h.shedder = ls
	h.rebuild()
}

func (h *testDispatcher) queryReq(tenant, principal, sourceID, target, idemKey string) Request {
	return Request{
		Op:             OpQuery,
		Tenant:         tenant,
		Principal:      principal,
		SourceID:       sourceID,
		IdempotencyKey: idemKey,
		Query: &core.Query{
			Source:    sourceID,
			Operation: core.OperationSelect,
			Target:    target,
			Filter: core.FilterDoc{
				Root: core.FilterNode{
					Op:    core.FilterOpEq,
					Field: "id",
					Values: []core.FilterValue{
						core.NewInt64FilterValue(1),
					},
				},
			},
		},
	}
}

func (h *testDispatcher) mutateReq(tenant, principal, sourceID, target string, verb core.MutationVerb, idemKey string) Request {
	return Request{
		Op:             OpMutate,
		Tenant:         tenant,
		Principal:      principal,
		SourceID:       sourceID,
		IdempotencyKey: idemKey,
		Mutation: &core.Mutation{
			Source:         sourceID,
			Verb:           verb,
			Target:         target,
			IdempotencyKey: idemKey,
		},
	}
}

func (h *testDispatcher) lastOutboxRecord(t *testing.T) IntentRecord {
	t.Helper()
	rec, ok := h.outbox.last()
	if !ok {
		t.Fatalf("outbox has no records")
	}
	return rec
}

type recordingOutbox struct {
	inner *InMemoryOutbox

	mu  sync.Mutex
	ids []string
}

func newRecordingOutbox(inner *InMemoryOutbox) *recordingOutbox {
	return &recordingOutbox{inner: inner}
}

func (r *recordingOutbox) Put(ctx context.Context, rec IntentRecord) (IntentRecord, error) {
	out, err := r.inner.Put(ctx, rec)
	if err == nil {
		r.mu.Lock()
		r.ids = append(r.ids, out.IntentID)
		r.mu.Unlock()
	}
	return out, err
}

func (r *recordingOutbox) Mark(ctx context.Context, intentID string, to Status) error {
	return r.inner.Mark(ctx, intentID, to)
}

func (r *recordingOutbox) Get(ctx context.Context, intentID string) (IntentRecord, error) {
	return r.inner.Get(ctx, intentID)
}

func (r *recordingOutbox) IncrementAttempts(ctx context.Context, intentID string) (int, error) {
	return r.inner.IncrementAttempts(ctx, intentID)
}

func (r *recordingOutbox) last() (IntentRecord, bool) {
	r.mu.Lock()
	if len(r.ids) == 0 {
		r.mu.Unlock()
		return IntentRecord{}, false
	}
	idval := r.ids[len(r.ids)-1]
	r.mu.Unlock()
	rec, err := r.inner.Get(context.Background(), idval)
	if err != nil {
		return IntentRecord{}, false
	}
	return rec, true
}

type adapterMixin struct{}

func (adapterMixin) Connect(_ context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &testConnection{tenant: cfg.Tenant, source: cfg.SourceID}, nil
}

func (adapterMixin) Ping(context.Context, core.Connection) error { return nil }

func (adapterMixin) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	return core.Health{Status: core.HealthHealthy}, nil
}

func (adapterMixin) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (adapterMixin) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "stream_unsupported")
}

func (adapterMixin) Transaction(context.Context, core.Connection, core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "transactions_unsupported")
}

func (adapterMixin) Subscribe(context.Context, core.Connection, core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions_unsupported")
}

type testConnection struct {
	tenant string
	source string

	mu     sync.Mutex
	closed bool
}

func (c *testConnection) ID() string { return c.tenant + "/" + c.source }

func (c *testConnection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

type panickingAdapter struct {
	adapterMixin
	id      core.AdapterID
	version string
	calls   atomic.Int64
}

func (p *panickingAdapter) ID() core.AdapterID { return p.id }

func (p *panickingAdapter) Version() string { return p.version }

func (p *panickingAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}

func (p *panickingAdapter) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{AdapterID: p.id, AdapterVersion: p.version}, nil
}

func (p *panickingAdapter) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	p.calls.Add(1)
	panic("test: panickingAdapter.Query")
}

func (p *panickingAdapter) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	p.calls.Add(1)
	panic("test: panickingAdapter.Mutate")
}

func (p *panickingAdapter) callCount() int { return int(p.calls.Load()) }

type retryableAdapter struct {
	adapterMixin
	id        core.AdapterID
	version   string
	failFirst int
	err       error
	calls     atomic.Int64
}

func (r *retryableAdapter) ID() core.AdapterID { return r.id }

func (r *retryableAdapter) Version() string { return r.version }

func (r *retryableAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}

func (r *retryableAdapter) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{AdapterID: r.id, AdapterVersion: r.version}, nil
}

func (r *retryableAdapter) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	n := int(r.calls.Add(1))
	if n <= r.failFirst {
		return core.Result{}, r.err
	}
	return core.Result{AdapterID: r.id, AdapterVersion: r.version, Consistency: core.ConsistencyStrong}, nil
}

func (r *retryableAdapter) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	n := int(r.calls.Add(1))
	if n <= r.failFirst {
		return core.Result{}, r.err
	}
	return core.Result{AdapterID: r.id, AdapterVersion: r.version, RowCount: 1, Consistency: core.ConsistencyStrong}, nil
}

func (r *retryableAdapter) callCount() int { return int(r.calls.Load()) }

type staticErrAdapter struct {
	adapterMixin
	id      core.AdapterID
	version string
	err     error
	calls   atomic.Int64
}

func (s *staticErrAdapter) ID() core.AdapterID { return s.id }

func (s *staticErrAdapter) Version() string { return s.version }

func (s *staticErrAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}

func (s *staticErrAdapter) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{AdapterID: s.id, AdapterVersion: s.version}, nil
}

func (s *staticErrAdapter) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	s.calls.Add(1)
	return core.Result{}, s.err
}

func (s *staticErrAdapter) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	s.calls.Add(1)
	return core.Result{}, s.err
}

func (s *staticErrAdapter) callCount() int { return int(s.calls.Load()) }

type erroringIdempotency struct {
	err error
}

func (e *erroringIdempotency) Lookup(context.Context, string, string) (core.Result, bool, error) {
	return core.Result{}, false, e.err
}

func (e *erroringIdempotency) Store(context.Context, string, string, core.Result) {}
