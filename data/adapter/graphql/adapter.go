package graphql

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const (
	defaultAdapterVersion                = "v0.1.0"
	adapterID             core.AdapterID = "graphql"
)

type Topic struct {
	Tenant    string
	Source    string
	Operation string
	Filter    core.FilterDoc
	Cursor    string
}

type EventBus interface {
	Subscribe(ctx context.Context, topic Topic) (core.Watch, error)
}

type adapterOpts struct {
	version  string
	driver   HttpDriver
	observer base.Observer
	sandbox  base.Sandbox
	bus      EventBus

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
	secretParams  map[string]string
}

type Option func(*adapterOpts)

func WithAdapterVersion(v string) Option {
	return func(o *adapterOpts) {
		if v != "" {
			o.version = v
		}
	}
}

func WithDriver(d HttpDriver) Option { return func(o *adapterOpts) { o.driver = d } }

func WithObserver(obs base.Observer) Option { return func(o *adapterOpts) { o.observer = obs } }

func WithSandbox(s base.Sandbox) Option { return func(o *adapterOpts) { o.sandbox = s } }

func WithEventBus(b EventBus) Option { return func(o *adapterOpts) { o.bus = b } }

func WithPolicyGate(g *policy.Gate) Option { return func(o *adapterOpts) { o.gate = g } }

func WithPolicyService(s *policy.Service) Option { return func(o *adapterOpts) { o.policyService = s } }

func WithPolicyCaller(c policy.Caller) Option { return func(o *adapterOpts) { o.policyCaller = c } }

func WithPolicySource(source string) Option { return func(o *adapterOpts) { o.policySource = source } }

// WithSecretParams supplies credentials keyed by option name; Connect fills them only where the source leaves that option empty.
func WithSecretParams(p map[string]string) Option { return func(o *adapterOpts) { o.secretParams = p } }

type GraphqlAdapter struct {
	*base.HttpAdapter

	version string
	errs    *ErrMap
	bus     EventBus

	mu     sync.Mutex
	cfg    GraphqlConfig
	auth   base.AuthStrategy
	driver HttpDriver
	nextID atomic.Int64

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
	secretParams  map[string]string
}

func New(opts ...Option) (*GraphqlAdapter, error) {
	o := adapterOpts{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("graphql: WithDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("graphql: WithObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("graphql: WithSandbox is required")
	}
	b, err := base.NewBaseAdapter(string(adapterID),
		base.WithObserver(o.observer),
		base.WithSandbox(o.sandbox),
	)
	if err != nil {
		return nil, err
	}
	ha := base.NewHttpAdapter(b, o.driver)
	if ha == nil {
		return nil, errors.New("graphql: NewHttpAdapter returned nil")
	}
	return &GraphqlAdapter{
		HttpAdapter:   ha,
		version:       o.version,
		errs:          NewErrMap(),
		bus:           o.bus,
		driver:        o.driver,
		gate:          o.gate,
		policyService: o.policyService,
		policyCaller:  o.policyCaller,
		policySource:  o.policySource,
		secretParams:  o.secretParams,
	}, nil
}

func (a *GraphqlAdapter) ID() core.AdapterID { return adapterID }

func (a *GraphqlAdapter) Version() string { return a.version }

func (a *GraphqlAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: a.bus != nil,
		ConsistencyModel:      core.ConsistencyEventual,
	}
}

type graphqlConnection struct {
	id        int64
	tenant    string
	source    string
	cfg       GraphqlConfig
	auth      base.AuthStrategy
	registry  *Registry
	closed    atomic.Bool
	closeOnce sync.Once
}

func (c *graphqlConnection) ID() string { return "graphql-" + strconv.FormatInt(c.id, 10) }

// Close zeroizes secret-bearing config fields. Idempotent.
func (c *graphqlConnection) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.cfg.Zeroize()
	})
	return nil
}

func (a *GraphqlAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "graphql_connect_tenant_required")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "graphql_connect_source_required")
	}
	cfg.Options = base.FillSecretParams(cfg.Options, a.secretParams)
	gc, err := ParseGraphqlConfig(cfg)
	if err != nil {
		return nil, err
	}
	bounds := Bounds{DepthMax: gc.DepthMax, ComplexityMax: gc.ComplexityMax}
	if gerr := CheckOperations(gc.Operations, bounds); gerr != nil {
		return nil, gerr
	}
	registry, rerr := NewRegistry(gc.Operations)
	if rerr != nil {
		return nil, rerr
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	a.cfg = gc

	allow, _ := base.NewAllowListWith(gc.AllowedHosts, gc.AllowPlaintext)
	auth, aerr := buildAuthStrategy(gc.Auth, allow, a.driver)
	if aerr != nil {
		return nil, aerr
	}
	a.auth = auth

	redirect := base.NewRedirectPolicy(gc.FollowRedirects, gc.RedirectHosts, gc.MaxRedirectHops, allow)
	rl := base.NewRateLimit(gc.RateLimitRPS, gc.RateLimitRPS, nil)
	a.HttpAdapter.Reconfigure(
		base.WithHttpAllowList(allow),
		base.WithHttpRedirect(redirect),
		base.WithHttpRateLimit(rl),
	)

	return &graphqlConnection{
		id:       a.nextID.Add(1),
		tenant:   cfg.Tenant,
		source:   cfg.SourceID,
		cfg:      gc,
		auth:     auth,
		registry: registry,
	}, nil
}

func (a *GraphqlAdapter) Ping(ctx context.Context, conn core.Connection) error {
	c, ok := conn.(*graphqlConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "graphql_conn_invalid_type")
	}
	if c.closed.Load() {
		return core.New(core.INVALID_QUERY, "graphql_conn_closed")
	}
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "head", URL: c.cfg.Endpoint}); cerr != nil {
		return cerr
	}
	return nil
}

// HealthCheck is metadata-only: no row values may transit this path.
func (a *GraphqlAdapter) HealthCheck(_ context.Context, _ core.Connection) (core.Health, error) {
	return core.Health{
		Status:          core.HealthHealthy,
		LastSuccessUnix: time.Now().Unix(),
		Detail:          map[string]string{"adapter": "graphql"},
	}, nil
}

func (a *GraphqlAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *GraphqlAdapter) Transaction(_ context.Context, _ core.Connection, _ core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "graphql_transaction_unsupported")
}

// OAuth reuses the adapter's AllowList so the token URL stays inside the SSRF perimeter.
func buildAuthStrategy(spec AuthSpec, allow base.AllowList, driver HttpDriver) (base.AuthStrategy, error) {
	switch spec.Kind {
	case AuthBearer:
		return &base.BearerStrategy{Token: spec.Token}, nil
	case AuthBasic:
		return &base.BasicStrategy{Username: spec.Username, Password: spec.Password}, nil
	case AuthAPIKeyHeader:
		return &base.APIKeyHeaderStrategy{HeaderName: spec.HeaderName, Token: spec.Token}, nil
	case AuthAPIKeyQuery:
		return &base.APIKeyQueryStrategy{ParamName: spec.ParamName, Token: spec.Token}, nil
	case AuthOAuthClientCreds:
		return &base.OAuthClientCredentialsStrategy{
			TokenURL:     spec.TokenURL,
			ClientID:     spec.ClientID,
			ClientSecret: spec.ClientSecret,
			Driver:       driver,
			AllowList:    allow,
		}, nil
	case AuthSigV4:
		return &base.SigV4Strategy{
			AccessKey: spec.AccessKey,
			SecretKey: spec.SecretKey,
			Region:    spec.Region,
			Service:   spec.Service,
		}, nil
	case AuthCustom:
		return &base.CustomStrategy{CustomName: spec.CustomName}, nil
	default:
		return nil, core.New(core.INVALID_QUERY, "graphql_auth_unknown")
	}
}
