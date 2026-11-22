package registry

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/dispatcher"
)

type catalogProvider interface {
	Catalog() AdapterCatalog
}

type RegistryResolver struct {
	reg Registry
}

func NewRegistryResolver(r Registry) *RegistryResolver {
	return &RegistryResolver{reg: r}
}

func (rr *RegistryResolver) Resolve(ctx context.Context, tenant, sourceID string) (dispatcher.ResolvedSource, error) {
	if rr.reg == nil {
		return dispatcher.ResolvedSource{}, core.New(core.INTERNAL_ERROR, "resolver: nil registry")
	}
	s, err := rr.reg.Get(ctx, tenant, sourceID)
	if err != nil {
		return dispatcher.ResolvedSource{}, err
	}
	if s.State != StateActive {
		return dispatcher.ResolvedSource{}, core.New(core.SCHEMA_NOT_FOUND, "source_not_active")
	}
	provider, ok := rr.reg.(catalogProvider)
	if !ok {
		return dispatcher.ResolvedSource{}, core.New(core.SCHEMA_NOT_FOUND, "catalog_unavailable")
	}
	adapter, err := provider.Catalog().Lookup(s.AdapterID)
	if err != nil {
		return dispatcher.ResolvedSource{}, err
	}
	conn, err := adapter.Connect(ctx, connectionConfig(s))
	if err != nil {
		return dispatcher.ResolvedSource{}, err
	}
	return dispatcher.ResolvedSource{Adapter: adapter, Connection: conn}, nil
}

var _ dispatcher.SourceResolver = (*RegistryResolver)(nil)
