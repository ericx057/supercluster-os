package zendesk

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/postgres"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const (
	defaultAdapterVersion                = "v0.1.0"
	adapterID             core.AdapterID = "zendesk"
)

type adapterOpts struct {
	version  string
	drv      postgres.Driver
	observer base.Observer
	sandbox  base.Sandbox
	gate     *policy.Gate
	svc      *policy.Service
	caller   policy.Caller
	source   string
}

type Option func(*adapterOpts)

func WithAdapterVersion(v string) Option {
	return func(o *adapterOpts) {
		if v != "" {
			o.version = v
		}
	}
}

func WithPostgresDriver(d postgres.Driver) Option { return func(o *adapterOpts) { o.drv = d } }
func WithObserver(obs base.Observer) Option       { return func(o *adapterOpts) { o.observer = obs } }
func WithSandbox(s base.Sandbox) Option           { return func(o *adapterOpts) { o.sandbox = s } }

// New refuses to build without a gate: this wraps a governed postgres adapter, so a gateless one would be an ungoverned path to a live database.
func WithPolicyGate(g *policy.Gate) Option { return func(o *adapterOpts) { o.gate = g } }

func WithPolicyService(s *policy.Service) Option { return func(o *adapterOpts) { o.svc = s } }

func WithPolicyCaller(c policy.Caller) Option { return func(o *adapterOpts) { o.caller = c } }

func WithPolicySource(source string) Option { return func(o *adapterOpts) { o.source = source } }

type ZendeskAdapter struct {
	version  string
	drv      postgres.Driver
	observer base.Observer
	sandbox  base.Sandbox
	gate     *policy.Gate
	svc      *policy.Service
	caller   policy.Caller
	source   string
	nextID   atomic.Int64
}

func New(opts ...Option) (*ZendeskAdapter, error) {
	o := adapterOpts{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&o)
	}
	if o.drv == nil {
		return nil, errors.New("zendesk: WithPostgresDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("zendesk: WithObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("zendesk: WithSandbox is required")
	}
	if o.gate == nil {
		return nil, errors.New("zendesk: WithPolicyGate is required (fail-closed: ungoverned adapter not permitted)")
	}
	if o.svc == nil {
		return nil, errors.New("zendesk: WithPolicyService is required (fail-closed: ungoverned adapter not permitted)")
	}
	return &ZendeskAdapter{
		version:  o.version,
		drv:      o.drv,
		observer: o.observer,
		sandbox:  o.sandbox,
		gate:     o.gate,
		svc:      o.svc,
		caller:   o.caller,
		source:   o.source,
	}, nil
}

func (a *ZendeskAdapter) ID() core.AdapterID { return adapterID }
func (a *ZendeskAdapter) Version() string    { return a.version }

func (a *ZendeskAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		SupportsSchemaWrite:   false,
		ConsistencyModel:      core.ConsistencyEventual,
	}
}

type zdConn struct {
	id    int64
	inner *postgres.PostgresAdapter
	conn  core.Connection
}

func (c *zdConn) ID() string   { return "zendesk-" + strconv.FormatInt(c.id, 10) }
func (c *zdConn) Close() error { return c.inner.Close(c.conn) }

func (a *ZendeskAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	pgCfg, err := postgres.ParsePgConfig(cfg)
	if err != nil {
		return nil, err
	}
	baseAdapter, err := base.NewBaseAdapter(string(adapterID),
		base.WithObserver(a.observer), base.WithSandbox(a.sandbox))
	if err != nil {
		return nil, err
	}
	inner, err := postgres.NewPostgresAdapter(baseAdapter, a.drv, pgCfg,
		postgres.WithPolicyGate(a.gate),
		postgres.WithPolicyService(a.svc),
		postgres.WithPolicyCaller(a.caller),
		postgres.WithPolicySource(a.source),
	)
	if err != nil {
		return nil, err
	}
	innerConn, err := inner.Connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &zdConn{id: a.nextID.Add(1), inner: inner, conn: innerConn}, nil
}

func asZdConn(conn core.Connection) (*zdConn, error) {
	c, ok := conn.(*zdConn)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "zendesk_conn_invalid_type")
	}
	return c, nil
}

// q.Target names the projection table directly, so an unknown target surfaces Postgres's not-found.
func (a *ZendeskAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	c, err := asZdConn(conn)
	if err != nil {
		return core.Result{}, err
	}
	return c.inner.Query(ctx, c.conn, q)
}

func (a *ZendeskAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	c, err := asZdConn(conn)
	if err != nil {
		return nil, err
	}
	return c.inner.Stream(ctx, c.conn, q)
}

func (a *ZendeskAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	c, err := asZdConn(conn)
	if err != nil {
		return core.Schema{}, err
	}
	return c.inner.Introspect(ctx, c.conn)
}

func (a *ZendeskAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return core.Result{}, core.New(core.FEATURE_DISABLED, "zendesk_mutate_unsupported")
}
func (a *ZendeskAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "zendesk_transaction_unsupported")
}
func (a *ZendeskAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "zendesk_subscribe_unsupported")
}

func (a *ZendeskAdapter) Ping(ctx context.Context, conn core.Connection) error {
	c, err := asZdConn(conn)
	if err != nil {
		return err
	}
	return c.inner.Ping(ctx, c.conn)
}

func (a *ZendeskAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	c, err := asZdConn(conn)
	if err != nil {
		return core.Health{}, err
	}
	return c.inner.HealthCheck(ctx, c.conn)
}

func (a *ZendeskAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}
