package mongodb

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const defaultAdapterVersion = "v0.1.0"

type MongoDBAdapter struct {
	*base.DocumentAdapter
	driver        Driver
	errs          *ErrMap
	version       string
	admission     *mongoAdmission
	mu            sync.Mutex
	client        Client
	cfg           MongoConfig
	connSeq       atomic.Uint64
	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
}

type AdapterOption func(*adapterOptions)

type adapterOptions struct {
	version       string
	sampleSize    int
	aggWhitelist  *base.AggregationWhitelist
	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
}

func WithAdapterVersion(v string) AdapterOption {
	return func(o *adapterOptions) {
		if v != "" {
			o.version = v
		}
	}
}

func WithAggregationWhitelist(w *base.AggregationWhitelist) AdapterOption {
	return func(o *adapterOptions) {
		if w != nil {
			o.aggWhitelist = w
		}
	}
}

func WithPolicyGate(g *policy.Gate) AdapterOption {
	return func(o *adapterOptions) { o.gate = g }
}

func WithPolicyService(s *policy.Service) AdapterOption {
	return func(o *adapterOptions) { o.policyService = s }
}

func WithPolicyCaller(c policy.Caller) AdapterOption {
	return func(o *adapterOptions) { o.policyCaller = c }
}

func WithPolicySource(source string) AdapterOption {
	return func(o *adapterOptions) { o.policySource = source }
}

func NewMongoDBAdapter(driver Driver, observer base.Observer, sandbox base.Sandbox, opts ...AdapterOption) (*MongoDBAdapter, error) {
	if driver == nil {
		return nil, core.New(core.INVALID_QUERY, "mongodb_adapter_requires_driver")
	}
	if observer == nil {
		return nil, core.New(core.INVALID_QUERY, "mongodb_adapter_requires_observer")
	}
	if sandbox == nil {
		return nil, core.New(core.INVALID_QUERY, "mongodb_adapter_requires_sandbox")
	}

	resolved := adapterOptions{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&resolved)
	}

	b, err := base.NewBaseAdapter("mongodb",
		base.WithObserver(observer),
		base.WithSandbox(sandbox),
	)
	if err != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, err)
	}

	docOpts := []base.DocumentOption{}
	if resolved.sampleSize > 0 {
		docOpts = append(docOpts, base.WithDocSampleSize(resolved.sampleSize))
	}
	if resolved.aggWhitelist != nil {
		docOpts = append(docOpts, base.WithDocAggregationWhitelist(resolved.aggWhitelist))
	}

	d := base.NewDocumentAdapter(b, mongoDocDriver{}, docOpts...)
	if d == nil {
		return nil, core.New(core.INTERNAL_ERROR, "mongodb_document_adapter_init_failed")
	}

	a := &MongoDBAdapter{
		DocumentAdapter: d,
		driver:          driver,
		errs:            NewErrMap(),
		version:         resolved.version,

		admission: newMongoAdmission(defaultMaxInFlight),

		gate:          resolved.gate,
		policyService: resolved.policyService,
		policyCaller:  resolved.policyCaller,
		policySource:  resolved.policySource,
	}
	return a, nil
}

func (a *MongoDBAdapter) ID() core.AdapterID { return "mongodb" }

func (a *MongoDBAdapter) Version() string { return a.version }

func (a *MongoDBAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "connect_tenant_required")
	}
	mongoCfg, err := ParseMongoConfig(cfg)
	if err != nil {
		return nil, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	client, dialErr := a.driver.Open(ctx, mongoCfg)
	if dialErr != nil {
		return nil, a.errs.Wrap(dialErr)
	}

	a.client = client
	a.cfg = mongoCfg

	a.admission = newMongoAdmission(mongoCfg.MaxInFlight)

	a.SetDetail(map[string]string{
		"database":    mongoCfg.Database,
		"replica_set": mongoCfg.ReplicaSet,
	})

	seq := a.connSeq.Add(1)
	conn := &mongoConnection{
		id:       "mongo-conn-" + strconv.FormatUint(seq, 10),
		tenantID: cfg.Tenant,
		sourceID: cfg.SourceID,
		cfg:      mongoCfg,
		client:   client,
		db:       client.Database(mongoCfg.Database),
	}
	return conn, nil
}

func (a *MongoDBAdapter) Ping(ctx context.Context, conn core.Connection) error {
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.New(core.INTERNAL_ERROR, "ping_wrong_connection_type")
	}
	if err := mc.client.Ping(ctx); err != nil {
		return a.errs.Wrap(err)
	}
	return nil
}

func (a *MongoDBAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if err := a.Ping(ctx, conn); err != nil {
		snap := a.HealthSnapshot()
		snap.Status = core.HealthUnhealthy
		return snap, err
	}
	return a.HealthSnapshot(), nil
}

func (a *MongoDBAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.New(core.INTERNAL_ERROR, "close_wrong_connection_type")
	}

	var closeErr error
	mc.closeOnce.Do(func() {
		mc.closed.Store(true)
		a.mu.Lock()
		client := a.client
		a.client = nil
		a.mu.Unlock()
		if client != nil {
			closeErr = client.Close(context.Background())
		}
	})
	if closeErr != nil {
		return a.errs.Wrap(closeErr)
	}
	return nil
}

func (a *MongoDBAdapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions_not_supported")
}

func (a *MongoDBAdapter) recordPoison(connID string, err error) {
	if !classifyMongoPoison(err) {
		return
	}
	a.Poison().Record(connID, base.ErrorClassConnection)
}

type mongoConnection struct {
	id        string
	tenantID  string
	sourceID  string
	cfg       MongoConfig
	client    Client
	db        Database
	closeOnce sync.Once
	closed    atomic.Bool
}

func (c *mongoConnection) ID() string { return c.id }

// The adapter owns the Client; closing it here would race MongoDBAdapter.Close.
func (c *mongoConnection) Close() error {
	c.closeOnce.Do(func() {})
	return nil
}

type mongoDocDriver struct{}

func (mongoDocDriver) Dial(_ context.Context, _ core.ConnectionConfig) (core.Connection, error) {
	return nil, core.New(core.INTERNAL_ERROR, "mongo_doc_driver_dial_not_routed")
}

var (
	_ base.DocumentDriver = mongoDocDriver{}
	_ core.Connection     = (*mongoConnection)(nil)
)
