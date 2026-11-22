package dispatcher

import (
	"context"
	"strings"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type IdentityVerifier interface {
	Verify(ctx context.Context, tenant, principal string) error
}

func NewStubIdentityVerifier() IdentityVerifier {
	return stubIdentityVerifier{}
}

type stubIdentityVerifier struct{}

func (stubIdentityVerifier) Verify(_ context.Context, tenant, principal string) error {
	if strings.TrimSpace(tenant) == "" {
		return core.New(core.PERMISSION_DENIED, "empty_tenant")
	}
	if strings.TrimSpace(principal) == "" {
		return core.New(core.PERMISSION_DENIED, "empty_principal")
	}
	return nil
}

type LoadShedder interface {
	Allow(ctx context.Context, op string) error
}

func NewNoopLoadShedder() LoadShedder {
	return noopLoadShedder{}
}

type noopLoadShedder struct{}

func (noopLoadShedder) Allow(_ context.Context, _ string) error {
	return nil
}

type RejectingLoadShedder struct{}

func (RejectingLoadShedder) Allow(context.Context, string) error {
	return core.New(core.RATE_LIMITED, "load_shed")
}

type ResolvedSource struct {
	Adapter    core.Adapter
	Connection core.Connection
}

type SourceResolver interface {
	Resolve(ctx context.Context, tenant, sourceID string) (ResolvedSource, error)
}

func NewInMemorySourceResolver() *InMemorySourceResolver {
	return &InMemorySourceResolver{
		entries: map[sourceKey]ResolvedSource{},
	}
}

type sourceKey struct {
	tenant string
	source string
}

type InMemorySourceResolver struct {
	mu      sync.RWMutex
	entries map[sourceKey]ResolvedSource
}

func (r *InMemorySourceResolver) Set(tenant, sourceID string, src ResolvedSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[sourceKey{tenant: tenant, source: sourceID}] = src
}

func (r *InMemorySourceResolver) Delete(tenant, sourceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, sourceKey{tenant: tenant, source: sourceID})
}

func (r *InMemorySourceResolver) Resolve(_ context.Context, tenant, sourceID string) (ResolvedSource, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	src, ok := r.entries[sourceKey{tenant: tenant, source: sourceID}]
	if !ok {
		return ResolvedSource{}, core.New(core.SCHEMA_NOT_FOUND, "source_not_found")
	}
	return src, nil
}
