package catalog

import (
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type EntityLink struct {
	Name        string // referenced by FederatedQuery.LinkRef.Name
	LeftSource  string
	LeftField   string
	RightSource string
	RightField  string
}

type EntityLinks interface {
	Get(tenant, name string) (EntityLink, error)
}

type InMemoryEntityLinks struct {
	mu    sync.RWMutex
	links map[string]map[string]EntityLink
}

func NewInMemoryEntityLinks() *InMemoryEntityLinks {
	return &InMemoryEntityLinks{
		links: make(map[string]map[string]EntityLink),
	}
}

func (l *InMemoryEntityLinks) Put(tenant string, link EntityLink) error {
	if tenant == "" {
		return core.New(core.INVALID_QUERY, "EntityLink tenant must be non-empty")
	}
	if link.Name == "" || link.LeftSource == "" || link.LeftField == "" ||
		link.RightSource == "" || link.RightField == "" {
		return core.New(core.INVALID_QUERY, "EntityLink has empty field")
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.links[tenant] == nil {
		l.links[tenant] = make(map[string]EntityLink)
	}
	l.links[tenant][link.Name] = link
	return nil
}

func (l *InMemoryEntityLinks) Get(tenant, name string) (EntityLink, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	tenantLinks, ok := l.links[tenant]
	if !ok {
		return EntityLink{}, core.New(core.SCHEMA_NOT_FOUND, "EntityLink not found")
	}

	link, ok := tenantLinks[name]
	if !ok {
		return EntityLink{}, core.New(core.SCHEMA_NOT_FOUND, "EntityLink not found")
	}

	return link, nil
}
