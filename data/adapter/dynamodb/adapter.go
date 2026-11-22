package dynamodb

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const defaultAdapterVersion = "v0.1.0"

type DynamoDBAdapter struct {
	*base.DocumentAdapter

	driver  Driver
	errs    *ErrMap
	version string

	mu     sync.Mutex
	client Client
	cfg    DynamoConfig

	// Starts at 1 so 0 means no connection yet.
	connSeq atomic.Uint64

	capacity *CapacityTracker

	admission *dynamoAdmission
	poison    *dynamoPoison
	cancel    *dynamoCancel

	// nil allows every request.
	gate         *policy.Gate
	policyCaller policy.Caller
	policySource string
}

type AdapterOption func(*adapterOptions)

type adapterOptions struct {
	version      string
	capacityNow  func() time.Time
	gate         *policy.Gate
	policyCaller policy.Caller
	policySource string
}

func WithAdapterVersion(v string) AdapterOption {
	return func(o *adapterOptions) {
		if v != "" {
			o.version = v
		}
	}
}

func WithCapacityNow(now func() time.Time) AdapterOption {
	return func(o *adapterOptions) {
		if now != nil {
			o.capacityNow = now
		}
	}
}

func WithPolicyGate(g *policy.Gate) AdapterOption {
	return func(o *adapterOptions) { o.gate = g }
}

func WithPolicyCaller(c policy.Caller) AdapterOption {
	return func(o *adapterOptions) { o.policyCaller = c }
}

func WithPolicySource(source string) AdapterOption {
	return func(o *adapterOptions) { o.policySource = source }
}

// A nil driver, observer or sandbox returns INVALID_QUERY.
func NewDynamoDBAdapter(driver Driver, observer base.Observer, sandbox base.Sandbox, opts ...AdapterOption) (*DynamoDBAdapter, error) {
	if driver == nil {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_adapter_requires_driver")
	}
	if observer == nil {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_adapter_requires_observer")
	}
	if sandbox == nil {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_adapter_requires_sandbox")
	}

	resolved := adapterOptions{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&resolved)
	}

	b, err := base.NewBaseAdapter("dynamodb",
		base.WithObserver(observer),
		base.WithSandbox(sandbox),
	)
	if err != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, err)
	}

	d := base.NewDocumentAdapter(b, dynamoDocDriver{})
	if d == nil {
		return nil, core.New(core.INTERNAL_ERROR, "dynamodb_document_adapter_init_failed")
	}

	return &DynamoDBAdapter{
		DocumentAdapter: d,
		driver:          driver,
		errs:            NewErrMap(),
		version:         resolved.version,
		capacity:        NewCapacityTracker(observer, resolved.capacityNow),
		admission:       newDynamoAdmission(0),
		poison:          newDynamoPoison(0),
		cancel:          newDynamoCancel(defaultStatementTimeout),

		gate:         resolved.gate,
		policyCaller: resolved.policyCaller,
		policySource: resolved.policySource,
	}, nil
}

func (a *DynamoDBAdapter) Capacity() *CapacityTracker { return a.capacity }

// Closed in the background: a blocking Close under the held mutex would stall concurrent Connect/Close.
func (a *DynamoDBAdapter) markClientPoisoned() {
	a.mu.Lock()
	old := a.client
	a.client = nil
	a.poison.Reset()
	a.mu.Unlock()
	if old != nil {
		go func() {
			_ = old.Close()
		}()
	}
}

func (a *DynamoDBAdapter) ID() core.AdapterID { return "dynamodb" }

func (a *DynamoDBAdapter) Version() string { return a.version }

// Not memoised: every call dials.
func (a *DynamoDBAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_connect_tenant_required")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_connect_source_required")
	}
	parsed, err := ParseDynamoConfig(cfg)
	if err != nil {
		return nil, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	client, dialErr := a.driver.Open(ctx, parsed)
	if dialErr != nil {
		return nil, a.errs.Wrap(dialErr)
	}

	a.client = client
	a.cfg = parsed

	a.capacity.Configure(parsed)

	// The poison detector deliberately survives reconnects.
	a.admission = newDynamoAdmission(parsed.MaxInFlight)
	a.cancel = newDynamoCancel(parsed.StatementTimeout)

	seq := a.connSeq.Add(1)
	return &dynamoConnection{
		client: client,
		id:     "dynamo-conn-" + strconv.FormatUint(seq, 10),
		tenant: cfg.Tenant,
		source: cfg.SourceID,
	}, nil
}

func (a *DynamoDBAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "dynamodb_close_foreign_connection")
	}

	closeErr := dc.closeClient()

	// A newer client stamped by a concurrent Connect must not be wiped.
	a.mu.Lock()
	if a.client == dc.client {
		a.client = nil
	}
	a.mu.Unlock()

	if closeErr != nil {
		return a.errs.Wrap(closeErr)
	}
	return nil
}

type dynamoConnection struct {
	client Client
	id     string

	tenant string
	source string

	closed atomic.Bool

	closeOnce sync.Once
	closeErr  error
}

func (c *dynamoConnection) ID() string { return c.id }

func (c *dynamoConnection) Close() error { return c.closeClient() }

func (c *dynamoConnection) closeClient() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		if c.client != nil {
			c.closeErr = c.client.Close()
		}
	})
	return c.closeErr
}

type dynamoDocDriver struct{}

func (dynamoDocDriver) Dial(_ context.Context, _ core.ConnectionConfig) (core.Connection, error) {
	return nil, core.New(core.INTERNAL_ERROR, "dynamo_doc_driver_dial_not_routed")
}

// DynamoDB has no ping RPC, so this describes the first allow-listed table.
// Bypasses WrapQuery so a diagnostic cannot trip the breaker.
func (a *DynamoDBAdapter) Ping(ctx context.Context, conn core.Connection) error {
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "dynamodb_ping_foreign_connection")
	}
	if dc.closed.Load() {
		return core.New(core.SOURCE_UNAVAILABLE, "dynamodb_ping_connection_closed")
	}
	if len(a.cfg.Tables) == 0 {
		return nil
	}
	_, err := dc.client.DescribeTable(ctx, DescribeTableInput{TableName: a.cfg.Tables[0]})
	if err != nil {
		return a.errs.Wrap(err)
	}
	return nil
}

func (a *DynamoDBAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	snap := a.HealthSnapshot()
	snap.ConnPoolMax = a.admission.Capacity()
	snap.ConnPoolUsed = a.admission.InFlight()
	if err := a.Ping(ctx, conn); err != nil {
		snap.Status = core.HealthUnhealthy
		return snap, err
	}
	if snap.Status == core.HealthUnspecified {
		snap.Status = core.HealthHealthy
	}
	return snap, nil
}

func (a *DynamoDBAdapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "dynamodb_subscriptions_not_supported")
}

var (
	_ core.Adapter        = (*DynamoDBAdapter)(nil)
	_ core.Connection     = (*dynamoConnection)(nil)
	_ base.DocumentDriver = dynamoDocDriver{}
)
