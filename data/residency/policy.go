package residency

import (
	"context"
	"sort"
	"strings"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Implementations must be safe for concurrent use and store and return clones.
type PolicyStore interface {
	Put(ctx context.Context, p ResidencyPolicy) error
	// A missing policy is SOURCE_NOT_FOUND; callers must treat it as fail-closed.
	Get(ctx context.Context, tenant string) (ResidencyPolicy, error)
	// Idempotent.
	Delete(ctx context.Context, tenant string) error
	// Sorted; never nil.
	Tenants(ctx context.Context) []string
}

type InMemoryStore struct {
	mu       sync.RWMutex
	policies map[string]ResidencyPolicy
}

func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{policies: make(map[string]ResidencyPolicy)}
}

var _ PolicyStore = (*InMemoryStore)(nil)

func (s *InMemoryStore) Put(ctx context.Context, p ResidencyPolicy) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	if err := p.Validate(); err != nil {
		return err
	}
	stored := p.Clone()
	s.mu.Lock()
	s.policies[stored.Tenant] = stored
	s.mu.Unlock()
	return nil
}

func (s *InMemoryStore) Get(ctx context.Context, tenant string) (ResidencyPolicy, error) {
	if err := ctxErr(ctx); err != nil {
		return ResidencyPolicy{}, err
	}
	if strings.TrimSpace(tenant) == "" {
		return ResidencyPolicy{}, core.New(core.INVALID_QUERY, "tenant: empty")
	}
	s.mu.RLock()
	stored, ok := s.policies[tenant]
	s.mu.RUnlock()
	if !ok {
		return ResidencyPolicy{}, core.New(core.SOURCE_NOT_FOUND, "residency policy: tenant not found")
	}
	return stored.Clone(), nil
}

// Empty tenant is rejected rather than a silent no-op.
func (s *InMemoryStore) Delete(ctx context.Context, tenant string) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	if strings.TrimSpace(tenant) == "" {
		return core.New(core.INVALID_QUERY, "tenant: empty")
	}
	s.mu.Lock()
	delete(s.policies, tenant)
	s.mu.Unlock()
	return nil
}

// A cancelled context returns an empty slice; there is no error return.
func (s *InMemoryStore) Tenants(ctx context.Context) []string {
	if ctx != nil && ctx.Err() != nil {
		return []string{}
	}
	s.mu.RLock()
	out := make([]string, 0, len(s.policies))
	for tenant := range s.policies {
		out = append(out, tenant)
	}
	s.mu.RUnlock()
	sort.Strings(out)
	return out
}

// A nil context is treated as live.
func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if ctx.Err() != nil {
		return core.New(core.CONTEXT_CANCELED, "context canceled")
	}
	return nil
}
