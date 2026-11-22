package s3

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

const defaultAdapterVersion = "v0.1.0"

type S3Adapter struct {
	*base.ObjectStorageAdapter

	driver  Driver
	errs    *ErrMap
	version string

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string

	mu     sync.Mutex
	client Client
	cfg    S3Config

	tenant   string
	sourceID string

	coercer EncryptionCoercer

	// Starts at 1 so 0 means no connection yet.
	nextConnID atomic.Int64
}

type adapterOpts struct {
	version  string
	observer base.Observer
	sandbox  base.Sandbox
	errs     *ErrMap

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

// Unset leaves the adapter ungated.
func WithPolicyGate(g *policy.Gate) Option { return func(o *adapterOpts) { o.gate = g } }

// Lets the adapter re-resolve the mandated directives the Gate strips.
func WithPolicyService(s *policy.Service) Option { return func(o *adapterOpts) { o.policyService = s } }

func WithPolicyCaller(c policy.Caller) Option { return func(o *adapterOpts) { o.policyCaller = c } }

func WithPolicySource(source string) Option { return func(o *adapterOpts) { o.policySource = source } }

func WithObserver(obs base.Observer) Option {
	return func(o *adapterOpts) {
		if obs != nil {
			o.observer = obs
		}
	}
}

func WithSandbox(sb base.Sandbox) Option {
	return func(o *adapterOpts) {
		if sb != nil {
			o.sandbox = sb
		}
	}
}

func WithErrMap(em *ErrMap) Option {
	return func(o *adapterOpts) {
		if em != nil {
			o.errs = em
		}
	}
}

type noopObserverImpl struct{}

func (noopObserverImpl) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {}
func (noopObserverImpl) RecordOp(_ context.Context, _ base.OpInfo)                             {}
func (noopObserverImpl) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type noopSandboxImpl struct{}

func (noopSandboxImpl) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

// driver is required (INVALID_QUERY if nil); nil observer and sandbox get no-op defaults.
func NewS3Adapter(driver Driver, observer base.Observer, sandbox base.Sandbox, opts ...Option) (*S3Adapter, error) {
	if driver == nil {
		return nil, core.New(core.INVALID_QUERY, "s3_adapter_requires_driver")
	}

	resolved := adapterOpts{
		version:  defaultAdapterVersion,
		observer: observer,
		sandbox:  sandbox,
		errs:     NewErrMap(),
	}
	for _, opt := range opts {
		opt(&resolved)
	}

	if resolved.observer == nil {
		resolved.observer = noopObserverImpl{}
	}
	if resolved.sandbox == nil {
		resolved.sandbox = noopSandboxImpl{}
	}

	b, err := base.NewBaseAdapter("s3",
		base.WithObserver(resolved.observer),
		base.WithSandbox(resolved.sandbox),
	)
	if err != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, err)
	}

	// Built with empty seams; Connect rebuilds it with the parsed prefix, encryption
	// and object-lock policies that Gate() enforces.
	initBase := base.NewObjectStorageAdapter(b, s3ObjectDriver{})
	if initBase == nil {
		return nil, core.New(core.INTERNAL_ERROR, "s3_object_storage_adapter_init_failed")
	}

	return &S3Adapter{
		ObjectStorageAdapter: initBase,
		driver:               driver,
		errs:                 resolved.errs,
		version:              resolved.version,
		gate:                 resolved.gate,
		policyService:        resolved.policyService,
		policyCaller:         resolved.policyCaller,
		policySource:         resolved.policySource,
	}, nil
}

func (s *S3Adapter) ID() core.AdapterID { return "s3" }

func (s *S3Adapter) Version() string { return s.version }

func (s *S3Adapter) Capabilities() core.Capabilities {
	return s3Capabilities()
}

func (s *S3Adapter) Coercer() EncryptionCoercer {
	s.mu.Lock()
	c := s.coercer
	s.mu.Unlock()
	return c
}

func (s *S3Adapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "s3_connect_tenant_required")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "s3_connect_source_required")
	}

	parsed, parseErr := ParseS3Config(cfg)
	if parseErr != nil {
		return nil, parseErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prefixSpecs := make([]base.PrefixSpec, 0, len(parsed.Buckets)*len(parsed.AllowedPrefixes))
	for _, bucket := range parsed.Buckets {
		for _, prefix := range parsed.AllowedPrefixes {
			prefixSpecs = append(prefixSpecs, base.PrefixSpec{
				Bucket: bucket,
				Prefix: prefix,
			})
		}
	}
	scope, scopeErr := base.NewPrefixScope(prefixSpecs)
	if scopeErr != nil {
		return nil, scopeErr
	}

	enc, encErr := base.NewEncryptionPolicy(parsed.Restricted, string(parsed.SSEMode), parsed.KMSKeyARN)
	if encErr != nil {
		return nil, encErr
	}

	client, dialErr := s.driver.Open(ctx, parsed)
	if dialErr != nil {
		return nil, s.errs.Wrap(dialErr)
	}

	// clientFn reads the latest client under mu, so the policy need not be rebuilt.
	lockChecker := base.LockChecker(NewObjectLockChecker(func() Client {
		s.mu.Lock()
		c := s.client
		s.mu.Unlock()
		return c
	}, time.Now))
	lockPolicy := base.ObjectLockPolicy{Checker: lockChecker}

	// Keep the BaseAdapter: it carries breaker, pool, poison, observer and sandbox.
	newBase := base.NewObjectStorageAdapter(
		s.ObjectStorageAdapter.BaseAdapter,
		s3ObjectDriver{},
		base.WithPrefixScope(scope),
		base.WithEncryptionPolicy(enc),
		base.WithObjectLockPolicy(lockPolicy),
		base.WithListCap(parsed.MaxList),
		base.WithObjectStreamThreshold(parsed.StreamThreshold),
	)
	if newBase == nil {
		_ = s.driver.Close(client)
		return nil, core.New(core.INTERNAL_ERROR, "s3_object_storage_adapter_rebind_failed")
	}
	s.ObjectStorageAdapter = newBase

	coercer, coercerErr := NewEncryptionCoercer(parsed.Restricted, string(parsed.SSEMode), parsed.KMSKeyARN)
	if coercerErr != nil {
		_ = s.driver.Close(client)
		return nil, coercerErr
	}
	s.coercer = coercer

	// Restricted buckets must default to aws:kms with a key. The bucket name is never echoed.
	if parsed.Restricted {
		for _, bucket := range parsed.Buckets {
			out, encCheckErr := client.GetBucketEncryption(ctx, GetBucketEncryptionInput{Bucket: bucket})
			if encCheckErr != nil {
				_ = s.driver.Close(client)
				return nil, core.New(core.PERMISSION_DENIED, "s3_connect_bucket_sse_mismatch")
			}
			if out.SSEAlgorithm != "aws:kms" || out.SSEKMSKeyID == "" {
				_ = s.driver.Close(client)
				return nil, core.New(core.PERMISSION_DENIED, "s3_connect_bucket_sse_mismatch")
			}
		}
	}

	s.client = client
	s.cfg = parsed
	s.tenant = cfg.Tenant
	s.sourceID = cfg.SourceID

	// The connection holds its own driver so conn.Close works without the adapter.
	seq := s.nextConnID.Add(1)
	return &s3Connection{
		id:     "s3-conn-" + strconv.FormatInt(seq, 10),
		driver: s.driver,
		client: client,
	}, nil
}

func (s *S3Adapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	sc, ok := conn.(*s3Connection)
	if !ok {
		return core.New(core.INVALID_QUERY, "s3_close_foreign_connection")
	}

	closeErr := sc.closeDriver()

	s.mu.Lock()
	if s.client == sc.client {
		s.client = nil
	}
	s.mu.Unlock()

	return closeErr
}

type s3Connection struct {
	id     string
	driver Driver
	client Client

	once     sync.Once
	closed   atomic.Bool
	closeErr error
}

func (c *s3Connection) ID() string { return c.id }

func (c *s3Connection) IsClosed() bool { return c.closed.Load() }

func (c *s3Connection) Close() error {
	return c.closeDriver()
}

func (c *s3Connection) closeDriver() error {
	c.once.Do(func() {
		c.closed.Store(true)
		if c.driver != nil && c.client != nil {
			c.closeErr = c.driver.Close(c.client)
		}
	})
	return c.closeErr
}

type s3ObjectDriver struct{}

func (s3ObjectDriver) Open(_ context.Context, _ core.ConnectionConfig) (core.Connection, error) {
	return nil, core.New(core.INTERNAL_ERROR, "s3_object_driver_open_not_routed")
}

// HeadObject on the first allowed prefix: no body download, minimal IAM surface.
// NoSuchKey still counts as healthy.
func (s *S3Adapter) Ping(ctx context.Context, conn core.Connection) error {
	sc, ok := conn.(*s3Connection)
	if !ok {
		return core.New(core.INVALID_QUERY, "s3_ping_foreign_connection")
	}
	if sc.IsClosed() {
		return core.New(core.SOURCE_UNAVAILABLE, "s3_ping_connection_closed")
	}

	s.mu.Lock()
	client := s.client
	cfg := s.cfg
	s.mu.Unlock()

	if client == nil {
		return core.New(core.SOURCE_UNAVAILABLE, "s3_ping_no_client")
	}

	bucket := ""
	prefix := ""
	if len(cfg.Buckets) > 0 {
		bucket = cfg.Buckets[0]
	}
	if len(cfg.AllowedPrefixes) > 0 {
		prefix = cfg.AllowedPrefixes[0]
	}

	if bucket == "" {
		return nil
	}

	_, err := client.HeadObject(ctx, HeadObjectInput{
		Bucket: bucket,
		Key:    prefix + "_ping",
	})
	if err != nil {
		if errors.Is(err, ErrNoSuchKey) {
			return nil
		}
		return s.errs.Wrap(err)
	}
	return nil
}

func (s *S3Adapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	snap := s.HealthSnapshot()
	if err := s.Ping(ctx, conn); err != nil {
		snap.Status = core.HealthUnhealthy
		return snap, err
	}
	if snap.Status == core.HealthUnspecified {
		snap.Status = core.HealthHealthy
	}
	return snap, nil
}

func (s *S3Adapter) Transaction(_ context.Context, _ core.Connection, _ core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "s3_transaction_unsupported")
}

func (s *S3Adapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "s3_subscribe_unsupported")
}

var (
	_ core.Adapter    = (*S3Adapter)(nil)
	_ core.Connection = (*s3Connection)(nil)
)
