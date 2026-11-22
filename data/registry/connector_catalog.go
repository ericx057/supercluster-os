package registry

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type AuthState string

const (
	AuthStateUnconfigured AuthState = "unconfigured"
	AuthStateOK           AuthState = "ok"
	AuthStateExpired      AuthState = "expired"
)

type ConnectorEntry struct {
	SourceID          string
	AdapterID         core.AdapterID
	Capabilities      core.Capabilities
	AuthState         AuthState
	LastSync          time.Time
	RateCeilingPerMin int
}

type ConnectorCatalog interface {
	Upsert(tenant string, e ConnectorEntry) error
	List(ctx context.Context, tenant string) ([]ConnectorEntry, error)
}

type InMemoryConnectorCatalog struct {
	mu              sync.RWMutex
	entriesByTenant map[string]map[string]ConnectorEntry
}

func NewInMemoryConnectorCatalog() *InMemoryConnectorCatalog {
	return &InMemoryConnectorCatalog{
		entriesByTenant: map[string]map[string]ConnectorEntry{},
	}
}

func (c *InMemoryConnectorCatalog) Upsert(tenant string, e ConnectorEntry) error {
	if tenant == "" {
		return core.New(core.INVALID_QUERY, "connector_catalog: empty tenant")
	}
	if e.SourceID == "" {
		return core.New(core.INVALID_QUERY, "connector_catalog: empty source_id")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entriesByTenant[tenant] == nil {
		c.entriesByTenant[tenant] = map[string]ConnectorEntry{}
	}
	c.entriesByTenant[tenant][e.SourceID] = e
	return nil
}

func (c *InMemoryConnectorCatalog) Remove(tenant, sourceID string) error {
	if tenant == "" {
		return core.New(core.INVALID_QUERY, "connector_catalog: empty tenant")
	}
	if sourceID == "" {
		return core.New(core.INVALID_QUERY, "connector_catalog: empty source_id")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	inner := c.entriesByTenant[tenant]
	if inner == nil {
		return nil
	}
	delete(inner, sourceID)
	if len(inner) == 0 {
		delete(c.entriesByTenant, tenant)
	}
	return nil
}

func (c *InMemoryConnectorCatalog) List(_ context.Context, tenant string) ([]ConnectorEntry, error) {
	c.mu.RLock()
	inner := c.entriesByTenant[tenant]
	out := make([]ConnectorEntry, 0, len(inner))
	for _, e := range inner {
		out = append(out, normalizeAuth(e))
	}
	c.mu.RUnlock()

	if len(out) == 0 {
		return []ConnectorEntry{}, nil
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].SourceID < out[j].SourceID
	})
	return out, nil
}

func normalizeAuth(e ConnectorEntry) ConnectorEntry {
	if e.AuthState == "" {
		e.AuthState = AuthStateUnconfigured
	}
	return e
}
