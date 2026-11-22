package grpc

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const (
	adapterID             core.AdapterID = "grpc"
	defaultAdapterVersion string         = "v0.1.0"
)

type adapterOpts struct {
	driver   Driver
	observer base.Observer
	sandbox  base.Sandbox
	version  string

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
	secretParams  map[string]string
}

type Option func(*adapterOpts)

func WithDriver(d Driver) Option { return func(o *adapterOpts) { o.driver = d } }

func WithObserver(obs base.Observer) Option { return func(o *adapterOpts) { o.observer = obs } }

func WithSandbox(s base.Sandbox) Option { return func(o *adapterOpts) { o.sandbox = s } }

func WithAdapterVersion(v string) Option {
	return func(o *adapterOpts) {
		if v != "" {
			o.version = v
		}
	}
}

func WithPolicyGate(g *policy.Gate) Option { return func(o *adapterOpts) { o.gate = g } }

func WithPolicyService(s *policy.Service) Option { return func(o *adapterOpts) { o.policyService = s } }

func WithPolicyCaller(c policy.Caller) Option { return func(o *adapterOpts) { o.policyCaller = c } }

func WithPolicySource(source string) Option { return func(o *adapterOpts) { o.policySource = source } }

// WithSecretParams supplies credentials keyed by option name; Connect fills them only where the source leaves that option empty.
func WithSecretParams(p map[string]string) Option { return func(o *adapterOpts) { o.secretParams = p } }

type GrpcAdapter struct {
	*base.RpcAdapter

	version string
	driver  Driver

	nextConn atomic.Int64

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
	secretParams  map[string]string
}

func New(opts ...Option) (*GrpcAdapter, error) {
	o := adapterOpts{version: defaultAdapterVersion}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("grpc: WithDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("grpc: WithObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("grpc: WithSandbox is required")
	}
	b, err := base.NewBaseAdapter(string(adapterID),
		base.WithObserver(o.observer),
		base.WithSandbox(o.sandbox),
	)
	if err != nil {
		return nil, err
	}
	return &GrpcAdapter{
		RpcAdapter:    base.NewRpcAdapter(b),
		version:       o.version,
		driver:        o.driver,
		gate:          o.gate,
		policyService: o.policyService,
		policyCaller:  o.policyCaller,
		policySource:  o.policySource,
		secretParams:  o.secretParams,
	}, nil
}

func (a *GrpcAdapter) ID() core.AdapterID { return adapterID }

func (a *GrpcAdapter) Version() string { return a.version }

func (a *GrpcAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		ConsistencyModel:      core.ConsistencyStrong,
	}
}

type grpcConnection struct {
	id          string
	cfg         GrpcConfig
	descriptors DescriptorSource
	operations  *OperationRegistry
	driver      Driver
	admission   *admission
	poison      *poisonClassifier
	closeOnce   sync.Once
	closed      atomic.Bool
}

func (c *grpcConnection) ID() string { return c.id }

// Close zeroizes every connection-bound secret. Idempotent.
func (c *grpcConnection) Close() error {
	c.closeOnce.Do(func() {
		if c.cfg.AuthToken != nil {
			c.cfg.AuthToken.Zeroize()
		}
		if c.cfg.AuthMetadataValue != nil {
			c.cfg.AuthMetadataValue.Zeroize()
		}
		if c.cfg.MTLSCert != nil {
			c.cfg.MTLSCert.Zeroize()
		}
		if c.cfg.MTLSKey != nil {
			c.cfg.MTLSKey.Zeroize()
		}
		c.closed.Store(true)
	})
	return nil
}

func (a *GrpcAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "grpc_config_tenant_missing")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "grpc_config_source_id_missing")
	}
	cfg.Options = base.FillSecretParams(cfg.Options, a.secretParams)
	parsed, err := ParseGrpcConfig(cfg.Options)
	if err != nil {
		return nil, err
	}
	src, err := a.descriptorSource(parsed)
	if err != nil {
		return nil, err
	}
	files, err := src.Files(ctx)
	if err != nil {
		return nil, core.Wrap(core.SOURCE_UNAVAILABLE, err)
	}
	reg, err := NewOperationRegistry(parsed.Operations, files)
	if err != nil {
		return nil, err
	}
	conn := &grpcConnection{
		id:          "grpc-" + strconv.FormatInt(a.nextConn.Add(1), 10),
		cfg:         parsed,
		descriptors: src,
		operations:  reg,
		driver:      a.driver,
		admission:   newAdmission(parsed.MaxInFlight),
		poison:      newPoisonClassifier(),
	}
	return conn, nil
}

func (a *GrpcAdapter) descriptorSource(cfg GrpcConfig) (DescriptorSource, error) {
	if cfg.DescriptorFiles != nil {
		return NewStaticSource(cfg.DescriptorFiles), nil
	}
	if cfg.AllowReflection {
		return NewReflectionSource(nil), nil
	}
	return nil, core.New(core.INVALID_QUERY, "grpc_config_descriptor_set_required")
}

// Sources without a registered "ping" operation return FEATURE_DISABLED.
func (a *GrpcAdapter) Ping(ctx context.Context, conn core.Connection) error {
	gc, err := castConnection(conn)
	if err != nil {
		return err
	}
	op, err := gc.operations.Resolve("ping")
	if err != nil {
		return core.New(core.FEATURE_DISABLED, "grpc_ping_not_registered")
	}
	timeout := gc.cfg.StatementTimeout
	ctx, cancel := withStatementTimeout(ctx, timeout)
	defer cancel()
	md := a.outgoingMetadata(ctx, gc.cfg, "")
	req := dynamicpb.NewMessage(op.Input)
	resp := dynamicpb.NewMessage(op.Output)
	if err := gc.driver.UnaryInvoke(ctx, op.Spec.Method, req, resp, md); err != nil {
		return MapStatus(err)
	}
	return nil
}

func (a *GrpcAdapter) HealthCheck(_ context.Context, conn core.Connection) (core.Health, error) {
	gc, err := castConnection(conn)
	if err != nil {
		return core.Health{}, err
	}
	status := core.HealthHealthy
	if gc.closed.Load() {
		status = core.HealthUnhealthy
	}
	return core.Health{
		Status:          status,
		ConnPoolUsed:    0,
		ConnPoolMax:     0,
		LastSuccessUnix: time.Now().Unix(),
		Detail: map[string]string{
			"target": gc.cfg.Target,
		},
	}, nil
}

func (a *GrpcAdapter) Close(conn core.Connection) error {
	gc, err := castConnection(conn)
	if err != nil {
		return err
	}
	return gc.Close()
}

func (a *GrpcAdapter) Transaction(_ context.Context, _ core.Connection, _ core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "grpc_transaction_unsupported")
}

func (a *GrpcAdapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "grpc_subscribe_unsupported")
}

func castConnection(conn core.Connection) (*grpcConnection, error) {
	gc, ok := conn.(*grpcConnection)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "grpc_connection_foreign")
	}
	return gc, nil
}

func (a *GrpcAdapter) outgoingMetadata(ctx context.Context, cfg GrpcConfig, idempotencyValue string) metadata.MD {
	md := metadata.MD{}
	switch cfg.Auth {
	case AuthBearer:
		if cfg.AuthToken != nil && !cfg.AuthToken.Empty() {
			md.Set("authorization", "Bearer "+string(cfg.AuthToken.Bytes()))
		}
	case AuthMetadata:
		if cfg.AuthMetadataValue != nil && !cfg.AuthMetadataValue.Empty() {
			md.Set(cfg.AuthMetadataKey, string(cfg.AuthMetadataValue.Bytes()))
		}
	}
	if idempotencyValue != "" {
		md.Set("x-supercluster-idempotency-key", idempotencyValue)
	}
	if outMD, ok := metadata.FromOutgoingContext(a.WithDeadlineMetadata(ctx)); ok {
		for k, v := range outMD {
			md[k] = append(md[k], v...)
		}
	}
	return md
}
