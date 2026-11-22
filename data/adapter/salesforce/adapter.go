package salesforce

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
	defaultAPIVersion                    = "v59.0"
	adapterID             core.AdapterID = "salesforce"
)

type TokenSource interface {
	AccessToken(ctx context.Context) (string, error)
}

type adapterOpts struct {
	version     string
	driver      HttpDriver
	observer    base.Observer
	sandbox     base.Sandbox
	tokenSource TokenSource

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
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
func WithTokenSource(tokenSource TokenSource) Option {
	return func(o *adapterOpts) { o.tokenSource = tokenSource }
}

func WithPolicyGate(g *policy.Gate) Option { return func(o *adapterOpts) { o.gate = g } }

func WithPolicyService(s *policy.Service) Option { return func(o *adapterOpts) { o.policyService = s } }

func WithPolicyCaller(c policy.Caller) Option { return func(o *adapterOpts) { o.policyCaller = c } }

func WithPolicySource(source string) Option { return func(o *adapterOpts) { o.policySource = source } }

type SalesforceAdapter struct {
	*base.HttpAdapter

	version     string
	tokenSource TokenSource
	driver      HttpDriver
	errs        *ErrMap

	mu     sync.Mutex
	cfg    SalesforceConfig
	auth   base.AuthStrategy
	nextID atomic.Int64

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
}

func New(opts ...Option) (*SalesforceAdapter, error) {
	o := adapterOpts{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("salesforce: WithDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("salesforce: WithObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("salesforce: WithSandbox is required")
	}
	if o.tokenSource == nil {
		return nil, errors.New("salesforce: WithTokenSource is required")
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
		return nil, errors.New("salesforce: NewHttpAdapter returned nil")
	}
	return &SalesforceAdapter{
		HttpAdapter:   httpAdapter,
		version:       o.version,
		tokenSource:   o.tokenSource,
		driver:        o.driver,
		errs:          NewErrMap(),
		gate:          o.gate,
		policyService: o.policyService,
		policyCaller:  o.policyCaller,
		policySource:  o.policySource,
	}, nil
}

func (a *SalesforceAdapter) ID() core.AdapterID { return adapterID }
func (a *SalesforceAdapter) Version() string    { return a.version }

func (a *SalesforceAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		SupportsSchemaWrite:   false,
		ConsistencyModel:      core.ConsistencyEventual,
	}
}

// No secret is stored: the token is fetched per request, so Close has nothing to zeroize.
type sfConnection struct {
	id        int64
	cfg       SalesforceConfig
	auth      base.AuthStrategy
	closed    atomic.Bool
	closeOnce sync.Once
}

func (c *sfConnection) ID() string { return "salesforce-" + strconv.FormatInt(c.id, 10) }

func (c *sfConnection) Close() error {
	c.closeOnce.Do(func() { c.closed.Store(true) })
	return nil
}

func (a *SalesforceAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "salesforce_connect_tenant_required")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "salesforce_connect_source_required")
	}
	parsed, err := ParseSalesforceConfig(cfg)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cfg = parsed

	allow, _ := base.NewAllowListWith(parsed.AllowedHosts, parsed.AllowPlaintext)
	auth := tokenSourceStrategy{tokenSource: a.tokenSource}
	a.auth = auth

	// Refuse redirects so a compromised endpoint cannot bounce a request to another host.
	redirect := base.NewRedirectPolicy(false, nil, 0, allow)
	rateLimit := base.NewRateLimit(parsed.RateLimitRPS, parsed.RateLimitRPS, nil)
	a.HttpAdapter.Reconfigure(
		base.WithHttpAllowList(allow),
		base.WithHttpRedirect(redirect),
		base.WithHttpRateLimit(rateLimit),
	)

	return &sfConnection{
		id:   a.nextID.Add(1),
		cfg:  parsed,
		auth: auth,
	}, nil
}

func (a *SalesforceAdapter) Ping(ctx context.Context, conn core.Connection) error {
	c, ok := conn.(*sfConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "salesforce_conn_invalid_type")
	}
	if c.closed.Load() {
		return core.New(core.INVALID_QUERY, "salesforce_conn_closed")
	}
	// Gate returns a typed *core.Error; returning it directly would box nil into a non-nil error.
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "head", URL: c.cfg.InstanceURL}); cerr != nil {
		return cerr
	}
	return nil
}

func (a *SalesforceAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return core.Health{
		Status:          core.HealthHealthy,
		LastSuccessUnix: time.Now().Unix(),
		Detail:          map[string]string{"adapter": "salesforce"},
	}, nil
}

func (a *SalesforceAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *SalesforceAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "salesforce_transaction_unsupported")
}

func (a *SalesforceAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "salesforce_subscribe_unsupported")
}
