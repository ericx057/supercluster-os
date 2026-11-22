package registry

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
)

type testRegistry struct {
	t *testing.T

	reg     *InMemoryRegistry
	writer  *recordingSourceWriter
	catalog *InMemoryAdapterCatalog
	noop    *countingNoopAdapter

	clock   func() time.Time
	advance func(d time.Duration)
}

func newTestRegistry(t *testing.T, opts ...Option) *testRegistry {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var nowAtomic atomic.Int64
	nowAtomic.Store(base.UnixNano())
	clock := func() time.Time {
		n := nowAtomic.Add(int64(time.Millisecond))
		return time.Unix(0, n).UTC()
	}
	advance := func(d time.Duration) {
		nowAtomic.Add(int64(d))
	}

	cat := NewInMemoryAdapterCatalog()
	noop := newCountingNoopAdapter("conformance-noop", "noop-0.1")
	cat.Set(core.AdapterID("conformance-noop"), noop)

	writer := newRecordingSourceWriter()

	merged := append([]Option{WithClock(clock)}, opts...)
	reg, err := NewInMemoryRegistry(cat, writer, merged...)
	if err != nil {
		t.Fatalf("NewInMemoryRegistry: %v", err)
	}

	return &testRegistry{
		t:       t,
		reg:     reg,
		writer:  writer,
		catalog: cat,
		noop:    noop,
		clock:   clock,
		advance: advance,
	}
}

type recordingSourceWriter struct {
	mu sync.Mutex

	registered []audit.SourceRegisteredEvent
	updated    []audit.SourceUpdatedEvent
	removed    []audit.SourceRemovedEvent

	registeredErr error
	updatedErr    error
	removedErr    error
}

func newRecordingSourceWriter() *recordingSourceWriter {
	return &recordingSourceWriter{}
}

func (w *recordingSourceWriter) WriteSourceRegistered(_ context.Context, e audit.SourceRegisteredEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.registeredErr != nil {
		err := w.registeredErr
		w.registeredErr = nil
		return err
	}
	w.registered = append(w.registered, e)
	return nil
}

func (w *recordingSourceWriter) WriteSourceUpdated(_ context.Context, e audit.SourceUpdatedEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.updatedErr != nil {
		err := w.updatedErr
		w.updatedErr = nil
		return err
	}
	w.updated = append(w.updated, e)
	return nil
}

func (w *recordingSourceWriter) WriteSourceRemoved(_ context.Context, e audit.SourceRemovedEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.removedErr != nil {
		err := w.removedErr
		w.removedErr = nil
		return err
	}
	w.removed = append(w.removed, e)
	return nil
}

func (w *recordingSourceWriter) Registered() []audit.SourceRegisteredEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.SourceRegisteredEvent, len(w.registered))
	copy(out, w.registered)
	return out
}

func (w *recordingSourceWriter) Updated() []audit.SourceUpdatedEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.SourceUpdatedEvent, len(w.updated))
	copy(out, w.updated)
	return out
}

func (w *recordingSourceWriter) Removed() []audit.SourceRemovedEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.SourceRemovedEvent, len(w.removed))
	copy(out, w.removed)
	return out
}

func (w *recordingSourceWriter) totalCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.registered) + len(w.updated) + len(w.removed)
}

type adapterMixin struct{}

func (adapterMixin) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}

func (adapterMixin) Ping(context.Context, core.Connection) error { return nil }

func (adapterMixin) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (adapterMixin) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{}, nil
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

func (adapterMixin) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	return core.Result{Consistency: core.ConsistencyStrong}, nil
}

func (adapterMixin) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	return core.Result{Consistency: core.ConsistencyStrong, RowCount: 1}, nil
}

type countingNoopAdapter struct {
	adapterMixin
	id           core.AdapterID
	version      string
	connects     atomic.Int64
	healthChecks atomic.Int64
}

func newCountingNoopAdapter(id core.AdapterID, version string) *countingNoopAdapter {
	return &countingNoopAdapter{id: id, version: version}
}

func (a *countingNoopAdapter) ID() core.AdapterID { return a.id }

func (a *countingNoopAdapter) Version() string { return a.version }

func (a *countingNoopAdapter) Connect(_ context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	seq := a.connects.Add(1)
	return &testConnection{tenant: cfg.Tenant, source: cfg.SourceID, seq: seq}, nil
}

func (a *countingNoopAdapter) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	a.healthChecks.Add(1)
	return core.Health{Status: core.HealthHealthy}, nil
}

func (a *countingNoopAdapter) connectCount() int { return int(a.connects.Load()) }

func (a *countingNoopAdapter) healthCheckCount() int { return int(a.healthChecks.Load()) }

type connectFailAdapter struct {
	adapterMixin
	id      core.AdapterID
	version string
	err     error
	calls   atomic.Int64
}

func newConnectFailAdapter(id core.AdapterID, version string, err error) *connectFailAdapter {
	return &connectFailAdapter{id: id, version: version, err: err}
}

func (a *connectFailAdapter) ID() core.AdapterID { return a.id }

func (a *connectFailAdapter) Version() string { return a.version }

func (a *connectFailAdapter) Connect(context.Context, core.ConnectionConfig) (core.Connection, error) {
	a.calls.Add(1)
	return nil, a.err
}

func (a *connectFailAdapter) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	return core.Health{Status: core.HealthHealthy}, nil
}

func (a *connectFailAdapter) connectCount() int { return int(a.calls.Load()) }

type healthFailAdapter struct {
	adapterMixin
	id       core.AdapterID
	version  string
	err      error
	connects atomic.Int64
	healths  atomic.Int64
}

func newHealthFailAdapter(id core.AdapterID, version string, err error) *healthFailAdapter {
	return &healthFailAdapter{id: id, version: version, err: err}
}

func (a *healthFailAdapter) ID() core.AdapterID { return a.id }

func (a *healthFailAdapter) Version() string { return a.version }

func (a *healthFailAdapter) Connect(_ context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	seq := a.connects.Add(1)
	return &testConnection{tenant: cfg.Tenant, source: cfg.SourceID, seq: seq}, nil
}

func (a *healthFailAdapter) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	a.healths.Add(1)
	return core.Health{}, a.err
}

func (a *healthFailAdapter) connectCount() int { return int(a.connects.Load()) }

func (a *healthFailAdapter) healthCheckCount() int { return int(a.healths.Load()) }

type testConnection struct {
	tenant string
	source string
	seq    int64

	mu     sync.Mutex
	closed bool
}

func (c *testConnection) ID() string {
	return c.tenant + "/" + c.source + "/" + strconv.FormatInt(c.seq, 10)
}

func (c *testConnection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}
