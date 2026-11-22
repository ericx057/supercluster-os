package conformance

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Distinctive so a NoopAdapter that reaches a live dispatcher stands out in audit.
const noopAdapterID core.AdapterID = "conformance-noop"

const noopAdapterVersion = "noop-0.1"

type noopAdapter struct {
	connSeq atomic.Int64
}

// NewNoopAdapter returns an in-memory self-test adapter; never register it on a
// live dispatcher.
func NewNoopAdapter() core.Adapter {
	return &noopAdapter{}
}

func (a *noopAdapter) ID() core.AdapterID { return noopAdapterID }

func (a *noopAdapter) Version() string { return noopAdapterVersion }

func (a *noopAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     false,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		SupportsSchemaWrite:   false,
		SupportsAggregation:   false,
		SupportsAsyncQuery:    false,
		MaxResultBytes:        0, // 0 = dispatcher default
		MaxRowsPerQuery:       0,
		ConsistencyModel:      core.ConsistencyStrong,
	}
}

func (a *noopAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "empty_tenant")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "empty_source_id")
	}
	id := a.connSeq.Add(1)
	return newNoopConnection(id, cfg.Tenant, cfg.SourceID), nil
}

func (a *noopAdapter) Ping(ctx context.Context, conn core.Connection) error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	nc, ok := conn.(*noopConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "foreign_connection")
	}
	if nc.isClosed() {
		return core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	return nil
}

func (a *noopAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if err := ctx.Err(); err != nil {
		return core.Health{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	nc, ok := conn.(*noopConnection)
	if !ok {
		return core.Health{}, core.New(core.INVALID_QUERY, "foreign_connection")
	}
	if nc.isClosed() {
		return core.Health{
			Status:       core.HealthUnhealthy,
			ConnPoolUsed: 0,
			ConnPoolMax:  1,
			CircuitState: core.CircuitOpen,
		}, nil
	}
	return core.Health{
		Status:          core.HealthHealthy,
		LatencyMs:       0,
		ConnPoolUsed:    1,
		ConnPoolMax:     1,
		CircuitState:    core.CircuitClosed,
		LastSuccessUnix: nc.lastSuccessUnix(),
		Detail: map[string]string{
			"adapter":         string(noopAdapterID),
			"adapter_version": noopAdapterVersion,
		},
	}, nil
}

func (a *noopAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *noopAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	if err := ctx.Err(); err != nil {
		return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	nc, ok := conn.(*noopConnection)
	if !ok {
		return core.Schema{}, core.New(core.INVALID_QUERY, "foreign_connection")
	}
	if nc.isClosed() {
		return core.Schema{}, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	return core.Schema{
		TenantID:       nc.tenant,
		SourceID:       nc.sourceID,
		AdapterID:      noopAdapterID,
		AdapterVersion: noopAdapterVersion,
	}, nil
}

func (a *noopAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	nc, ok := conn.(*noopConnection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "foreign_connection")
	}
	if nc.isClosed() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	if q.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "empty_target")
	}
	if q.Target == notFoundCanaryTarget {
		return core.Result{}, core.New(core.SCHEMA_NOT_FOUND, "target_not_found")
	}
	nc.recordSuccess()
	return core.Result{
		AdapterID:      noopAdapterID,
		AdapterVersion: noopAdapterVersion,
		RowCount:       0,
		BytesRead:      0,
		Consistency:    core.ConsistencyStrong,
	}, nil
}

func (a *noopAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	nc, ok := conn.(*noopConnection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "foreign_connection")
	}
	if nc.isClosed() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	if m.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "empty_target")
	}
	if m.Target == notFoundCanaryTarget {
		return core.Result{}, core.New(core.SCHEMA_NOT_FOUND, "target_not_found")
	}
	if m.Verb != core.MutationVerbInsert && m.IdempotencyKey == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "missing_idempotency_key")
	}
	nc.recordSuccess()
	return core.Result{
		AdapterID:      noopAdapterID,
		AdapterVersion: noopAdapterVersion,
		RowCount:       1,
		BytesRead:      0,
		Consistency:    core.ConsistencyStrong,
	}, nil
}

func (a *noopAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "streaming_unsupported")
}

func (a *noopAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "transactions_unsupported")
}

func (a *noopAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions_unsupported")
}

type noopConnection struct {
	id       string
	tenant   string
	sourceID string

	mu             sync.Mutex
	closed         bool
	lastSuccessSec int64
}

func newNoopConnection(seq int64, tenant, sourceID string) *noopConnection {
	return &noopConnection{
		id:       noopConnectionID(seq, tenant, sourceID),
		tenant:   tenant,
		sourceID: sourceID,
	}
}

func noopConnectionID(seq int64, tenant, sourceID string) string {
	return string(noopAdapterID) + "/" + tenant + "/" + sourceID + "/" + strconv.FormatInt(seq, 10)
}

func (c *noopConnection) ID() string { return c.id }

func (c *noopConnection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *noopConnection) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *noopConnection) recordSuccess() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastSuccessSec = time.Now().Unix()
}

func (c *noopConnection) lastSuccessUnix() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastSuccessSec
}
