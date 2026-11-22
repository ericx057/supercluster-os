package residency

import (
	"context"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Service struct {
	store    PolicyStore
	enforcer Enforcer
	keyring  *KeyRing
	sink     Sink
	provider KMSProvider
}

type ServiceOption func(*Service) error

// Without it MasterKeyFor returns INVALID_QUERY.
func WithServiceProvider(p KMSProvider) ServiceOption {
	return func(s *Service) error {
		if p == nil {
			return core.New(core.INVALID_QUERY, "service: nil provider")
		}
		s.provider = p
		return nil
	}
}

func NewService(store PolicyStore, sink Sink, opts ...ServiceOption) (*Service, error) {
	if store == nil {
		return nil, core.New(core.INVALID_QUERY, "service: nil store")
	}
	if sink == nil {
		return nil, core.New(core.INVALID_QUERY, "service: nil sink")
	}
	enforcer, err := NewDefaultEnforcer(store, sink)
	if err != nil {
		return nil, err
	}
	keyring, err := NewKeyRing(store, sink)
	if err != nil {
		return nil, err
	}
	svc := &Service{
		store:    store,
		enforcer: enforcer,
		keyring:  keyring,
		sink:     sink,
	}
	for _, opt := range opts {
		if err := opt(svc); err != nil {
			return nil, err
		}
	}
	return svc, nil
}

func (s *Service) PutPolicy(ctx context.Context, p ResidencyPolicy) error {
	return s.store.Put(ctx, p)
}

// Callers must fail closed on SOURCE_NOT_FOUND.
func (s *Service) GetPolicy(ctx context.Context, tenant string) (ResidencyPolicy, error) {
	return s.store.Get(ctx, tenant)
}

func (s *Service) DeletePolicy(ctx context.Context, tenant string) error {
	return s.store.Delete(ctx, tenant)
}

func (s *Service) ListTenants(ctx context.Context) []string {
	return s.store.Tenants(ctx)
}

func (s *Service) CheckRegistration(ctx context.Context, tenant string, region Region) (Decision, error) {
	return s.enforcer.CheckRegistration(ctx, tenant, region)
}

func (s *Service) CheckConnect(ctx context.Context, tenant string, region Region) (Decision, error) {
	return s.enforcer.CheckConnect(ctx, tenant, region)
}

func (s *Service) CheckAuditExport(ctx context.Context, tenant string, region Region) (Decision, error) {
	return s.enforcer.CheckAuditExport(ctx, tenant, region)
}

func (s *Service) CheckRequest(ctx context.Context, tenant string, region Region) (Decision, error) {
	return s.enforcer.CheckRequest(ctx, tenant, region)
}

func (s *Service) BindKey(ctx context.Context, tenant string, region Region, keyID string) error {
	return s.keyring.BindKey(ctx, tenant, region, keyID)
}

func (s *Service) RegisterReplica(ctx context.Context, tenant string, region Region) error {
	return s.keyring.RegisterReplica(ctx, tenant, region)
}

func (s *Service) ReplicateAll(ctx context.Context, tenant string) error {
	return s.keyring.ReplicateAll(ctx, tenant)
}

func (s *Service) Locator(ctx context.Context, tenant string) (KeyLocator, error) {
	return s.keyring.Locator(ctx, tenant)
}

func (s *Service) ResolveRegion(ctx context.Context, tenant string, region Region) (string, error) {
	return s.keyring.ResolveRegion(ctx, tenant, region)
}

func (s *Service) Unbind(ctx context.Context, tenant string) error {
	return s.keyring.Unbind(ctx, tenant)
}

// INVALID_QUERY when no provider was wired.
func (s *Service) MasterKeyFor(tenant string, region Region) (*KMSMasterKey, error) {
	if s.provider == nil {
		return nil, core.New(core.INVALID_QUERY, "service: no kms provider configured")
	}
	if strings.TrimSpace(tenant) == "" {
		return nil, core.New(core.INVALID_QUERY, "service: empty tenant")
	}
	if err := region.Validate(); err != nil {
		return nil, err
	}
	return NewKMSMasterKey(s.keyring, s.provider, tenant, region)
}
