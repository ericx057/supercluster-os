package gmeet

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
	adapterID             core.AdapterID = "gmeet"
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

type GMeetAdapter struct {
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

func New(opts ...Option) (*GMeetAdapter, error) {
	o := adapterOpts{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&o)
	}
	if o.drv == nil {
		return nil, errors.New("gmeet: WithPostgresDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("gmeet: WithObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("gmeet: WithSandbox is required")
	}
	if o.gate == nil {
		return nil, errors.New("gmeet: WithPolicyGate is required (fail-closed: ungoverned adapter not permitted)")
	}
	if o.svc == nil {
		return nil, errors.New("gmeet: WithPolicyService is required (fail-closed: ungoverned adapter not permitted)")
	}
	return &GMeetAdapter{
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

func (a *GMeetAdapter) ID() core.AdapterID { return adapterID }
func (a *GMeetAdapter) Version() string    { return a.version }

func (a *GMeetAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		SupportsSchemaWrite:   false,
		ConsistencyModel:      core.ConsistencyEventual,
	}
}

type gmConn struct {
	id    int64
	inner *postgres.PostgresAdapter
	conn  core.Connection
}

func (c *gmConn) ID() string   { return "gmeet-" + strconv.FormatInt(c.id, 10) }
func (c *gmConn) Close() error { return c.inner.Close(c.conn) }

func (a *GMeetAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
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
	return &gmConn{id: a.nextID.Add(1), inner: inner, conn: innerConn}, nil
}

func asGmConn(conn core.Connection) (*gmConn, error) {
	c, ok := conn.(*gmConn)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "gmeet_conn_invalid_type")
	}
	return c, nil
}

// q.Target names the projection table directly, so an unknown target surfaces Postgres's not-found.
func (a *GMeetAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	c, err := asGmConn(conn)
	if err != nil {
		return core.Result{}, err
	}
	return c.inner.Query(ctx, c.conn, q)
}

func (a *GMeetAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	c, err := asGmConn(conn)
	if err != nil {
		return nil, err
	}
	return c.inner.Stream(ctx, c.conn, q)
}

func (a *GMeetAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	c, err := asGmConn(conn)
	if err != nil {
		return core.Schema{}, err
	}
	return c.inner.Introspect(ctx, c.conn)
}

func (a *GMeetAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return core.Result{}, core.New(core.FEATURE_DISABLED, "gmeet_mutate_unsupported")
}
func (a *GMeetAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "gmeet_transaction_unsupported")
}
func (a *GMeetAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "gmeet_subscribe_unsupported")
}

func (a *GMeetAdapter) Ping(ctx context.Context, conn core.Connection) error {
	c, err := asGmConn(conn)
	if err != nil {
		return err
	}
	return c.inner.Ping(ctx, c.conn)
}

func (a *GMeetAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	c, err := asGmConn(conn)
	if err != nil {
		return core.Health{}, err
	}
	return c.inner.HealthCheck(ctx, c.conn)
}

func (a *GMeetAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}
