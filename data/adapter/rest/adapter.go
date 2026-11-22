package rest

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
	adapterID             core.AdapterID = "rest"
)

type adapterOpts struct {
	version  string
	driver   HttpDriver
	observer base.Observer
	sandbox  base.Sandbox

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

func WithDriver(d HttpDriver) Option        { return func(o *adapterOpts) { o.driver = d } }
func WithObserver(obs base.Observer) Option { return func(o *adapterOpts) { o.observer = obs } }
func WithSandbox(s base.Sandbox) Option     { return func(o *adapterOpts) { o.sandbox = s } }

// WithPolicyGate: when unset the seam is inert.
func WithPolicyGate(g *policy.Gate) Option { return func(o *adapterOpts) { o.gate = g } }

func WithPolicyService(s *policy.Service) Option { return func(o *adapterOpts) { o.policyService = s } }

func WithPolicyCaller(c policy.Caller) Option { return func(o *adapterOpts) { o.policyCaller = c } }

func WithPolicySource(source string) Option { return func(o *adapterOpts) { o.policySource = source } }

// WithSecretParams: credentials keyed by option name, filled in where the source leaves that key empty.
func WithSecretParams(p map[string]string) Option { return func(o *adapterOpts) { o.secretParams = p } }

type RestAdapter struct {
	*base.HttpAdapter

	version string
	errs    *ErrMap

	mu     sync.Mutex
	cfg    RestConfig
	auth   base.AuthStrategy
	codec  Codec
	driver HttpDriver
	nextID atomic.Int64

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
	secretParams  map[string]string
}

func New(opts ...Option) (*RestAdapter, error) {
	o := adapterOpts{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("rest: WithDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("rest: WithObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("rest: WithSandbox is required")
	}
	b, err := base.NewBaseAdapter(string(adapterID),
		base.WithObserver(o.observer),
		base.WithSandbox(o.sandbox),
	)
	if err != nil {
		return nil, err
	}
	httpAdapter := base.NewHttpAdapter(b, o.driver)
	if httpAdapter == nil {
		return nil, errors.New("rest: NewHttpAdapter returned nil")
	}
	return &RestAdapter{
		HttpAdapter:   httpAdapter,
		version:       o.version,
		errs:          NewErrMap(),
		driver:        o.driver,
		gate:          o.gate,
		policyService: o.policyService,
		policyCaller:  o.policyCaller,
		policySource:  o.policySource,
		secretParams:  o.secretParams,
	}, nil
}

func (a *RestAdapter) ID() core.AdapterID { return adapterID }
func (a *RestAdapter) Version() string    { return a.version }

func (a *RestAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		ConsistencyModel:      core.ConsistencyEventual,
	}
}

type restConnection struct {
	id        int64
	cfg       RestConfig
	auth      base.AuthStrategy
	codec     Codec
	closed    atomic.Bool
	closeOnce sync.Once
}

func (c *restConnection) ID() string { return "rest-" + strconv.FormatInt(c.id, 10) }

func (c *restConnection) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.cfg.Zeroize()
	})
	return nil
}

func (a *RestAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "rest_connect_tenant_required")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "rest_connect_source_required")
	}
	cfg.Options = base.FillSecretParams(cfg.Options, a.secretParams)
	rc, err := ParseRestConfig(cfg)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cfg = rc

	allow, _ := base.NewAllowListWith(rc.AllowedHosts, rc.AllowPlaintext)
	auth, err := buildAuthStrategy(rc.Auth, allow, a.driver)
	if err != nil {
		return nil, err
	}
	codec := codecFor(rc.ContentType)

	a.auth = auth
	a.codec = codec

	redirect := base.NewRedirectPolicy(rc.FollowRedirects, rc.RedirectHosts, rc.MaxRedirectHops, allow)
	rateLimit := base.NewRateLimit(rc.RateLimitRPS, rc.RateLimitRPS, nil)
	a.HttpAdapter.Reconfigure(
		base.WithHttpAllowList(allow),
		base.WithHttpRedirect(redirect),
		base.WithHttpRateLimit(rateLimit),
	)

	return &restConnection{
		id:    a.nextID.Add(1),
		cfg:   rc,
		auth:  auth,
		codec: codec,
	}, nil
}

func (a *RestAdapter) Ping(ctx context.Context, conn core.Connection) error {
	c, ok := conn.(*restConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "rest_conn_invalid_type")
	}
	if c.closed.Load() {
		return core.New(core.INVALID_QUERY, "rest_conn_closed")
	}
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "head", URL: c.cfg.BaseURL}); cerr != nil {
		return cerr
	}
	return nil
}

func (a *RestAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return core.Health{
		Status:          core.HealthHealthy,
		LastSuccessUnix: time.Now().Unix(),
		Detail:          map[string]string{"adapter": "rest"},
	}, nil
}

func (a *RestAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *RestAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "rest_transaction_unsupported")
}

func (a *RestAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "rest_subscribe_unsupported")
}

// OAuth inherits the adapter's AllowList so the token URL stays inside the SSRF perimeter.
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
		return nil, core.New(core.INVALID_QUERY, "rest_auth_unknown")
	}
}
