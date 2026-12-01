// Package catalog is the tenant-scoped, read-only schema projection over the
// connector registry. It never opens adapter connections.
package catalog

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

type SchemaSource interface {
	Schema(ctx context.Context, tenant, source string) (core.Schema, error)
}

const (
	// schemaTimeout bounds one source's introspection, so a stalled host cannot hold the build.
	schemaTimeout = 5 * time.Second
	// degradedRetry caps how long a build with a failed source is served before a retry.
	degradedRetry = 30 * time.Second
	// AuthStateUnavailable marks a source whose schema could not be read at the last build.
	AuthStateUnavailable = "unavailable"
)

type SourceSchema struct {
	Source    string
	AuthState string
	Objects   []core.SchemaObject
	// AggregateOnly names Objects the caller may aggregate but not read.
	AggregateOnly []string
	// Fresh is true when the source has valid credentials AND at least one object.
	Fresh bool
}

type UnifiedSchema struct {
	Sources []SourceSchema
	Links   []EntityLink
}

type cachedTenant struct {
	schema UnifiedSchema
	built  time.Time
	// degraded: at least one source failed introspection in this build.
	degraded bool
}

// UnifiedCatalog is safe for concurrent use.
type UnifiedCatalog struct {
	reg       registry.ConnectorCatalog
	schemaSrc SchemaSource
	links     EntityLinks

	mu    sync.Mutex
	cache map[string]*cachedTenant
	gen   map[string]uint64

	// ttl 0 caches until Invalidate. A source failing a rebuild keeps its last good
	// objects, marked unavailable.
	ttl time.Duration
	now func() time.Time

	schemaTimeout time.Duration
}

// WithTTL sets the schema cache lifetime and returns c. Zero (or negative)
// means no expiry. Call it before the catalog is shared.
func (c *UnifiedCatalog) WithTTL(ttl time.Duration) *UnifiedCatalog {
	if ttl < 0 {
		ttl = 0
	}
	c.ttl = ttl
	return c
}

func (c *UnifiedCatalog) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// fresh must be called with c.mu held.
func (c *UnifiedCatalog) fresh(e *cachedTenant) bool {
	if e == nil {
		return false
	}
	life := c.ttl
	if e.degraded && (life == 0 || life > degradedRetry) {
		life = degradedRetry
	}
	return life == 0 || c.clock().Sub(e.built) < life
}

func lastGood(prev *cachedTenant, source string) []core.SchemaObject {
	if prev == nil {
		return nil
	}
	for _, s := range prev.schema.Sources {
		if s.Source == source {
			return s.Objects
		}
	}
	return nil
}

func NewUnifiedCatalog(reg registry.ConnectorCatalog, src SchemaSource, links EntityLinks) *UnifiedCatalog {
	return &UnifiedCatalog{
		reg:       reg,
		schemaSrc: src,
		links:     links,
		cache:     map[string]*cachedTenant{},
		gen:       map[string]uint64{},

		schemaTimeout: schemaTimeout,
	}
}

func (c *UnifiedCatalog) LastSync(ctx context.Context, tenant, source string) (time.Time, error) {
	if c.reg == nil {
		return time.Time{}, core.New(core.SOURCE_UNAVAILABLE, "catalog: nil collaborator")
	}
	entries, err := c.reg.List(ctx, tenant)
	if err != nil {
		return time.Time{}, err
	}
	for _, e := range entries {
		if e.SourceID == source {
			return e.LastSync, nil
		}
	}
	return time.Time{}, core.New(core.SOURCE_NOT_FOUND, "catalog: unknown source "+source)
}

// Unified fails on a registry error; one source's schema error marks only that
// source unavailable.
func (c *UnifiedCatalog) Unified(ctx context.Context, tenant string) (UnifiedSchema, error) {
	if c.reg == nil || c.schemaSrc == nil || c.links == nil {
		return UnifiedSchema{}, core.New(core.SOURCE_UNAVAILABLE, "catalog: nil collaborator")
	}
	if tenant == "" {
		return UnifiedSchema{}, core.New(core.INVALID_QUERY, "catalog: tenant must be non-empty")
	}

	// The lock is held only for cache reads and writes, never across I/O.

	c.mu.Lock()
	prev := c.cache[tenant]
	buildGen := c.gen[tenant]
	if c.fresh(prev) {
		u := cloneUnifiedSchema(prev.schema)
		c.mu.Unlock()
		return u, nil
	}
	c.mu.Unlock()

	entries, err := c.reg.List(ctx, tenant)
	if err != nil {
		return UnifiedSchema{}, err
	}

	// Sources are read concurrently, so N stalled sources cost one timeout, not N.
	type read struct {
		schema core.Schema
		err    error
	}
	reads := make([]read, len(entries))
	var wg sync.WaitGroup
	for i, e := range entries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sctx, cancel := context.WithTimeout(ctx, c.schemaTimeout)
			defer cancel()
			reads[i].schema, reads[i].err = c.schemaSrc.Schema(sctx, tenant, e.SourceID)
		}()
	}
	wg.Wait()
	// The caller going away aborts the build; only a source's own failure is isolated.
	if err := ctx.Err(); err != nil {
		return UnifiedSchema{}, err
	}

	sources := make([]SourceSchema, 0, len(entries))
	degraded := false
	for i, e := range entries {
		schema, err := reads[i].schema, reads[i].err
		if err != nil {
			slog.Warn("catalog: source schema unavailable; serving its last good objects", "tenant", tenant, "source", e.SourceID, "err", err)
			degraded = true
			sources = append(sources, SourceSchema{Source: e.SourceID, AuthState: AuthStateUnavailable, Objects: lastGood(prev, e.SourceID)})
			continue
		}
		sources = append(sources, SourceSchema{
			Source:    e.SourceID,
			AuthState: string(e.AuthState),
			Objects:   schema.Objects,
			Fresh:     e.AuthState == registry.AuthStateOK && len(schema.Objects) > 0,
		})
	}

	u := UnifiedSchema{Sources: sources, Links: nil}

	c.mu.Lock()
	if existing := c.cache[tenant]; c.fresh(existing) {
		u = existing.schema
	} else if c.gen[tenant] == buildGen {
		c.cache[tenant] = &cachedTenant{schema: u, built: c.clock(), degraded: degraded}
	}
	out := cloneUnifiedSchema(u)
	c.mu.Unlock()
	return out, nil
}

func (c *UnifiedCatalog) Object(ctx context.Context, tenant, source, object string) (core.SchemaObject, error) {
	if tenant == "" || source == "" || object == "" {
		return core.SchemaObject{}, core.New(core.INVALID_QUERY, "catalog: tenant, source, and object must be non-empty")
	}

	u, err := c.Unified(ctx, tenant)
	if err != nil {
		return core.SchemaObject{}, err
	}

	for _, src := range u.Sources {
		if src.Source != source {
			continue
		}
		for _, obj := range src.Objects {
			if obj.Name == object {
				return obj, nil
			}
		}
		// The object may exist; this build could not see the source at all.
		if src.AuthState == AuthStateUnavailable {
			return core.SchemaObject{}, core.New(core.SOURCE_UNAVAILABLE, "catalog: source unavailable: "+source)
		}
		return core.SchemaObject{}, core.New(core.SCHEMA_NOT_FOUND, "catalog: object not found: "+object)
	}
	return core.SchemaObject{}, core.New(core.SCHEMA_NOT_FOUND, "catalog: source not found: "+source)
}

// Link fails closed on a nil store, unknown name, or cross-tenant access.
func (c *UnifiedCatalog) Link(tenant, name string) (EntityLink, error) {
	if c.links == nil {
		return EntityLink{}, core.New(core.SOURCE_UNAVAILABLE, "catalog: nil entity-link store")
	}
	return c.links.Get(tenant, name)
}

func (c *UnifiedCatalog) Invalidate(tenant string) {
	c.mu.Lock()
	delete(c.cache, tenant)
	if c.gen == nil {
		c.gen = map[string]uint64{}
	}
	c.gen[tenant]++
	c.mu.Unlock()
}

func cloneUnifiedSchema(u UnifiedSchema) UnifiedSchema {
	out := UnifiedSchema{
		Sources: make([]SourceSchema, len(u.Sources)),
	}
	if len(u.Links) > 0 {
		out.Links = append([]EntityLink(nil), u.Links...)
	}
	for i, src := range u.Sources {
		cp := src
		if len(src.Objects) > 0 {
			cp.Objects = make([]core.SchemaObject, len(src.Objects))
			for j, obj := range src.Objects {
				ocp := obj
				if len(obj.Columns) > 0 {
					ocp.Columns = append([]core.SchemaColumn(nil), obj.Columns...)
				}
				cp.Objects[j] = ocp
			}
		}
		out.Sources[i] = cp
	}
	return out
}
