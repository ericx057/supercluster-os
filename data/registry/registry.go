package registry

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
)

const DefaultCardinalityCap = 10000

const DefaultSoftDeleteGrace = 7 * 24 * time.Hour

const CardinalityAlertFraction = 0.80

type Registry interface {
	Register(ctx context.Context, s Source) (Source, error)
	Update(ctx context.Context, s Source) (Source, error)
	Disable(ctx context.Context, tenant, id string) error
	Get(ctx context.Context, tenant, id string) (Source, error)
	ListActive(ctx context.Context, tenant string) []Source
	SweepExpired(ctx context.Context) int
}

type AdapterCatalog interface {
	Lookup(id core.AdapterID) (core.Adapter, error)
}

type InMemoryAdapterCatalog struct {
	mu       sync.RWMutex
	adapters map[core.AdapterID]core.Adapter
}

func NewInMemoryAdapterCatalog() *InMemoryAdapterCatalog {
	return &InMemoryAdapterCatalog{adapters: map[core.AdapterID]core.Adapter{}}
}

func (c *InMemoryAdapterCatalog) Set(id core.AdapterID, a core.Adapter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.adapters[id] = a
}

func (c *InMemoryAdapterCatalog) Lookup(id core.AdapterID) (core.Adapter, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	a, ok := c.adapters[id]
	if !ok {
		return nil, core.New(core.SCHEMA_NOT_FOUND, "adapter_not_registered")
	}
	return a, nil
}

type CardinalityCap struct {
	Cap        int
	OnApproach func(tenant string, current, cap int)
}

type Option func(*InMemoryRegistry)

func WithCardinalityCap(c CardinalityCap) Option {
	return func(r *InMemoryRegistry) {
		if c.Cap <= 0 {
			c.Cap = DefaultCardinalityCap
		}
		r.cardinality = c
	}
}

func WithSoftDeleteGrace(d time.Duration) Option {
	return func(r *InMemoryRegistry) {
		if d <= 0 {
			d = DefaultSoftDeleteGrace
		}
		r.grace = d
	}
}

func WithClock(now func() time.Time) Option {
	return func(r *InMemoryRegistry) {
		if now == nil {
			return
		}
		r.now = now
	}
}

type sourceKey struct {
	tenant string
	id     string
}

type InMemoryRegistry struct {
	mu            sync.Mutex
	entries       map[sourceKey]*Source
	catalog       AdapterCatalog
	audit         audit.SourceWriter
	cardinality   CardinalityCap
	grace         time.Duration
	now           func() time.Time
	eventSeq      atomic.Int64
	approachFired map[string]bool
	drains        *drainCoordinator
}

func NewInMemoryRegistry(
	catalog AdapterCatalog,
	auditWriter audit.SourceWriter,
	opts ...Option,
) (*InMemoryRegistry, error) {
	if catalog == nil {
		return nil, core.New(core.INTERNAL_ERROR, "registry: nil AdapterCatalog")
	}
	if auditWriter == nil {
		return nil, core.New(core.INTERNAL_ERROR, "registry: nil SourceWriter")
	}
	r := &InMemoryRegistry{
		entries:       map[sourceKey]*Source{},
		catalog:       catalog,
		audit:         auditWriter,
		cardinality:   CardinalityCap{Cap: DefaultCardinalityCap},
		grace:         DefaultSoftDeleteGrace,
		now:           time.Now,
		approachFired: map[string]bool{},
		drains:        newDrainCoordinator(),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r, nil
}

func (r *InMemoryRegistry) Catalog() AdapterCatalog {
	return r.catalog
}

func (r *InMemoryRegistry) Register(ctx context.Context, s Source) (Source, error) {
	if err := s.Validate(); err != nil {
		return Source{}, err
	}
	adapter, err := r.catalog.Lookup(s.AdapterID)
	if err != nil {
		return Source{}, err
	}

	key := sourceKey{tenant: s.Tenant, id: s.ID}
	r.mu.Lock()
	if err := ctx.Err(); err != nil {
		r.mu.Unlock()
		return Source{}, core.Wrap(core.INVALID_QUERY, err, core.Field{Key: "stage", Value: "register_ctx"})
	}
	if _, exists := r.entries[key]; exists {
		r.mu.Unlock()
		return Source{}, core.New(core.INVALID_QUERY, "duplicate_source")
	}
	if r.atCapacityLocked(s.Tenant) {
		r.mu.Unlock()
		return Source{}, core.New(core.QUERY_TOO_EXPENSIVE, "cardinality_cap_exceeded")
	}
	r.mu.Unlock()

	// Probe outside the lock so a slow Connect cannot block other tenants; re-check after.
	conn, err := adapter.Connect(ctx, connectionConfig(s))
	if err != nil {
		return Source{}, err
	}
	defer func() { _ = adapter.Close(conn) }()
	if _, err := adapter.HealthCheck(ctx, conn); err != nil {
		return Source{}, err
	}

	r.mu.Lock()
	if _, exists := r.entries[key]; exists {
		r.mu.Unlock()
		return Source{}, core.New(core.INVALID_QUERY, "duplicate_source")
	}
	if r.atCapacityLocked(s.Tenant) {
		r.mu.Unlock()
		return Source{}, core.New(core.QUERY_TOO_EXPENSIVE, "cardinality_cap_exceeded")
	}
	now := r.now()
	stored := copySource(s)
	stored.State = StateActive
	stored.CreatedAt = now
	stored.UpdatedAt = now
	stored.DisabledAt = time.Time{}
	r.entries[key] = &stored
	postCount := r.activeCountLocked(s.Tenant)
	fireApproach, approachCurrent, approachCap := r.maybeMarkApproachLocked(s.Tenant, postCount)
	out := copySource(stored)
	r.mu.Unlock()

	if fireApproach && r.cardinality.OnApproach != nil {
		r.cardinality.OnApproach(s.Tenant, approachCurrent, approachCap)
	}

	evt := audit.SourceRegisteredEvent{
		EventID:     r.nextEventID("src-reg", s.Tenant, s.ID),
		TenantID:    s.Tenant,
		OperatorID:  operatorFromContext(ctx),
		SourceID:    s.ID,
		AdapterID:   s.AdapterID,
		DisplayName: s.DisplayName,
		Sensitivity: s.Sensitivity.String(),
		Region:      s.Region,
		Timestamp:   now,
	}
	if err := r.audit.WriteSourceRegistered(ctx, evt); err != nil {
		r.mu.Lock()
		delete(r.entries, key)
		r.mu.Unlock()
		return Source{}, wrapAuditError(err, "source_registered")
	}
	return out, nil
}

func (r *InMemoryRegistry) Update(ctx context.Context, s Source) (Source, error) {
	if err := s.Validate(); err != nil {
		return Source{}, err
	}
	key := sourceKey{tenant: s.Tenant, id: s.ID}
	r.mu.Lock()
	existing, ok := r.entries[key]
	if !ok {
		if r.sourceExistsInAnotherTenantLocked(s.Tenant, s.ID) {
			r.mu.Unlock()
			return Source{}, core.New(core.INVALID_QUERY, "tenant_mismatch")
		}
		r.mu.Unlock()
		return Source{}, core.New(core.SCHEMA_NOT_FOUND, "source_not_found")
	}
	if existing.Tenant != s.Tenant {
		r.mu.Unlock()
		return Source{}, core.New(core.INVALID_QUERY, "tenant_mismatch")
	}
	priorSnapshot := copySource(*existing)
	changed := diffChangedFields(*existing, s)
	now := r.now()
	updated := copySource(s)
	updated.State = existing.State
	updated.CreatedAt = existing.CreatedAt
	updated.UpdatedAt = now
	updated.DisabledAt = existing.DisabledAt
	r.entries[key] = &updated
	out := copySource(updated)
	r.mu.Unlock()

	evt := audit.SourceUpdatedEvent{
		EventID:       r.nextEventID("src-upd", s.Tenant, s.ID),
		TenantID:      s.Tenant,
		OperatorID:    operatorFromContext(ctx),
		SourceID:      s.ID,
		AdapterID:     s.AdapterID,
		ChangedFields: changed,
		Timestamp:     now,
	}
	if err := r.audit.WriteSourceUpdated(ctx, evt); err != nil {
		r.mu.Lock()
		if cur, ok := r.entries[key]; ok && cur == &updated {
			restored := priorSnapshot
			r.entries[key] = &restored
		}
		r.mu.Unlock()
		return Source{}, wrapAuditError(err, "source_updated")
	}
	return out, nil
}

func (r *InMemoryRegistry) Disable(ctx context.Context, tenant, id string) error {
	key := sourceKey{tenant: tenant, id: id}
	r.mu.Lock()
	existing, ok := r.entries[key]
	if !ok {
		r.mu.Unlock()
		return core.New(core.SCHEMA_NOT_FOUND, "source_not_found")
	}
	priorState := existing.State
	priorDisabledAt := existing.DisabledAt
	priorUpdatedAt := existing.UpdatedAt
	now := r.now()
	existing.State = StateDisabled
	existing.DisabledAt = now
	existing.UpdatedAt = now
	adapterID := existing.AdapterID
	r.mu.Unlock()

	evt := audit.SourceRemovedEvent{
		EventID:    r.nextEventID("src-rem", tenant, id),
		TenantID:   tenant,
		OperatorID: operatorFromContext(ctx),
		SourceID:   id,
		AdapterID:  adapterID,
		Timestamp:  now,
	}
	if err := r.audit.WriteSourceRemoved(ctx, evt); err != nil {
		r.mu.Lock()
		if cur, ok := r.entries[key]; ok {
			cur.State = priorState
			cur.DisabledAt = priorDisabledAt
			cur.UpdatedAt = priorUpdatedAt
		}
		r.mu.Unlock()
		return wrapAuditError(err, "source_removed")
	}
	return nil
}

func (r *InMemoryRegistry) Get(_ context.Context, tenant, id string) (Source, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	existing, ok := r.entries[sourceKey{tenant: tenant, id: id}]
	if !ok {
		return Source{}, core.New(core.SCHEMA_NOT_FOUND, "source_not_found")
	}
	return copySource(*existing), nil
}

func (r *InMemoryRegistry) ListActive(_ context.Context, tenant string) []Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Source, 0, len(r.entries))
	for k, v := range r.entries {
		if k.tenant == tenant && v.State == StateActive {
			out = append(out, copySource(*v))
		}
	}
	return out
}

func (r *InMemoryRegistry) SweepExpired(_ context.Context) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	swept := 0
	for k, v := range r.entries {
		if v.State != StateDisabled {
			continue
		}
		if now.Sub(v.DisabledAt) < r.grace {
			continue
		}
		delete(r.entries, k)
		swept++
	}
	return swept
}

func (r *InMemoryRegistry) activeCountLocked(tenant string) int {
	n := 0
	for k, v := range r.entries {
		if k.tenant == tenant && v.State == StateActive {
			n++
		}
	}
	return n
}

func (r *InMemoryRegistry) atCapacityLocked(tenant string) bool {
	return r.activeCountLocked(tenant)+1 > r.cardinality.Cap
}

func (r *InMemoryRegistry) sourceExistsInAnotherTenantLocked(tenant, id string) bool {
	for k := range r.entries {
		if k.id == id && k.tenant != tenant {
			return true
		}
	}
	return false
}

func (r *InMemoryRegistry) maybeMarkApproachLocked(tenant string, postCount int) (bool, int, int) {
	if r.cardinality.OnApproach == nil {
		return false, postCount, r.cardinality.Cap
	}
	threshold := int(math.Ceil(float64(r.cardinality.Cap) * CardinalityAlertFraction))
	if threshold < 1 {
		threshold = 1
	}
	if postCount < threshold {
		return false, postCount, r.cardinality.Cap
	}
	if r.approachFired[tenant] {
		return false, postCount, r.cardinality.Cap
	}
	r.approachFired[tenant] = true
	return true, postCount, r.cardinality.Cap
}

func (r *InMemoryRegistry) nextEventID(prefix, tenant, id string) string {
	seq := r.eventSeq.Add(1)
	return prefix + "-" + tenant + "-" + id + "-" + strconv.FormatInt(seq, 10)
}

func copySource(s Source) Source {
	out := s
	if s.Options != nil {
		opts := make(map[string]string, len(s.Options))
		for k, v := range s.Options {
			opts[k] = v
		}
		out.Options = opts
	}
	if s.AllowedRegions != nil {
		regions := make([]string, len(s.AllowedRegions))
		copy(regions, s.AllowedRegions)
		out.AllowedRegions = regions
	}
	return out
}

func diffChangedFields(oldS, newS Source) []string {
	checks := []struct {
		name    string
		changed bool
	}{
		{"adapter_id", oldS.AdapterID != newS.AdapterID},
		{"allowed_regions", !reflect.DeepEqual(oldS.AllowedRegions, newS.AllowedRegions)},
		{"audit_level", oldS.AuditLevel != newS.AuditLevel},
		{"display_name", oldS.DisplayName != newS.DisplayName},
		{"endpoint", oldS.Endpoint != newS.Endpoint},
		{"options", !reflect.DeepEqual(oldS.Options, newS.Options)},
		{"owner", oldS.Owner != newS.Owner},
		{"pool_config", oldS.PoolConfig != newS.PoolConfig},
		{"region", oldS.Region != newS.Region},
		{"secret_ref", oldS.SecretRef != newS.SecretRef},
		{"sensitivity", oldS.Sensitivity != newS.Sensitivity},
	}
	out := make([]string, 0, len(checks))
	for _, c := range checks {
		if c.changed {
			out = append(out, c.name)
		}
	}
	return out
}

func wrapAuditError(err error, stage string) error {
	var coreErr *core.Error
	if errors.As(err, &coreErr) {
		return coreErr
	}
	return core.Wrap(core.INTERNAL_ERROR, err, core.Field{Key: "stage", Value: stage})
}

func connectionConfig(s Source) core.ConnectionConfig {
	cfg := core.ConnectionConfig{
		Tenant:    s.Tenant,
		SourceID:  s.ID,
		Endpoint:  s.Endpoint,
		AdapterID: s.AdapterID,
		SecretRef: s.SecretRef,
	}
	if len(s.Options) > 0 {
		opts := make(map[string]string, len(s.Options))
		for k, v := range s.Options {
			opts[k] = v
		}
		cfg.Options = opts
	}
	return cfg
}
