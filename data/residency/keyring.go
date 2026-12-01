package residency

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type KeyLocator struct {
	Tenant        string
	PrimaryRegion Region
	// Opaque and provider-specific; never key material.
	KeyID string
	// Sorted; empty until operator opt-in.
	Replicas []Region
}

type KeyRingOption func(*KeyRing) error

func WithKeyRingClock(c func() time.Time) KeyRingOption {
	return func(k *KeyRing) error {
		if c == nil {
			return core.New(core.INVALID_QUERY, "keyring: nil clock")
		}
		k.clock = c
		return nil
	}
}

func WithKeyRingIDFunc(f func() string) KeyRingOption {
	return func(k *KeyRing) error {
		if f == nil {
			return core.New(core.INVALID_QUERY, "keyring: nil id func")
		}
		k.newEventID = f
		return nil
	}
}

type KeyRing struct {
	store      PolicyStore
	sink       Sink
	clock      func() time.Time
	newEventID func() string
	mu         sync.RWMutex
	bindings   map[string]*binding
}

// Held by pointer so RegisterReplica can update Replicas in place under the write lock.
type binding struct {
	PrimaryRegion Region
	KeyID         string
	Replicas      map[Region]struct{}
}

func NewKeyRing(store PolicyStore, sink Sink, opts ...KeyRingOption) (*KeyRing, error) {
	if store == nil {
		return nil, core.New(core.INVALID_QUERY, "keyring: nil store")
	}
	if sink == nil {
		return nil, core.New(core.INVALID_QUERY, "keyring: nil sink")
	}
	k := &KeyRing{
		store:      store,
		sink:       sink,
		clock:      time.Now,
		newEventID: defaultID,
		bindings:   make(map[string]*binding),
	}
	for _, opt := range opts {
		if err := opt(k); err != nil {
			return nil, err
		}
	}
	return k, nil
}

// Re-binding the same (region, keyID) is idempotent; any other re-bind is INVALID_QUERY.
func (k *KeyRing) BindKey(ctx context.Context, tenant string, region Region, keyID string) error {
	if strings.TrimSpace(tenant) == "" {
		return core.New(core.INVALID_QUERY, "keyring: empty tenant")
	}
	if err := region.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(keyID) == "" {
		return core.New(core.INVALID_QUERY, "keyring: empty key_id")
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}

	policy, err := k.store.Get(ctx, tenant)
	if err != nil {
		return err
	}
	if region != policy.Primary {
		return core.New(core.RESIDENCY_VIOLATION,
			"keyring: bind region must equal residency primary")
	}

	k.mu.Lock()
	defer k.mu.Unlock()
	existing, ok := k.bindings[tenant]
	if ok {
		if existing.PrimaryRegion != region || existing.KeyID != keyID {
			return core.New(core.INVALID_QUERY,
				"keyring: tenant already bound; rotation is out of scope")
		}
		return nil
	}
	k.bindings[tenant] = &binding{
		PrimaryRegion: region,
		KeyID:         keyID,
		Replicas:      make(map[Region]struct{}),
	}
	return nil
}

// Refused replications still emit a ResidencyDecisionEvent.
func (k *KeyRing) RegisterReplica(ctx context.Context, tenant string, region Region) error {
	if strings.TrimSpace(tenant) == "" {
		return core.New(core.INVALID_QUERY, "keyring: empty tenant")
	}
	if err := region.Validate(); err != nil {
		return err
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}

	policy, err := k.store.Get(ctx, tenant)
	if err != nil {
		return err
	}

	k.mu.RLock()
	b, bound := k.bindings[tenant]
	k.mu.RUnlock()
	if !bound {
		return core.New(core.INVALID_QUERY,
			"keyring: tenant has no primary binding")
	}
	if region == b.PrimaryRegion {
		return core.New(core.INVALID_QUERY,
			"keyring: cannot replicate to primary region")
	}

	if !policy.ReplicationOptIn {
		dec := Deny(tenant, region, ViolationKeyReplication,
			"residency: replication not opted in by tenant",
			RedirectHint{Region: policy.Primary})
		return k.publishDeny(ctx, dec, "residency: replication opt-in required")
	}
	if !policy.Allows(region) {
		dec := Deny(tenant, region, ViolationKeyReplication,
			"residency: replica region not in allowed_regions",
			RedirectHint{Region: policy.Primary})
		return k.publishDeny(ctx, dec, "residency: replica region not in allowed_regions")
	}

	return k.recordReplica(ctx, tenant, b, region)
}

// Requires ReplicationOptIn.
func (k *KeyRing) ReplicateAll(ctx context.Context, tenant string) error {
	if strings.TrimSpace(tenant) == "" {
		return core.New(core.INVALID_QUERY, "keyring: empty tenant")
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}

	policy, err := k.store.Get(ctx, tenant)
	if err != nil {
		return err
	}

	k.mu.RLock()
	b, bound := k.bindings[tenant]
	k.mu.RUnlock()
	if !bound {
		return core.New(core.INVALID_QUERY,
			"keyring: tenant has no primary binding")
	}

	if !policy.ReplicationOptIn {
		dec := Deny(tenant, b.PrimaryRegion, ViolationKeyReplication,
			"residency: replication not opted in by tenant",
			RedirectHint{Region: policy.Primary})
		return k.publishDeny(ctx, dec, "residency: replication opt-in required")
	}

	for _, target := range policy.AllowedRegions {
		if target == b.PrimaryRegion {
			continue
		}
		if err := k.recordReplica(ctx, tenant, b, target); err != nil {
			return err
		}
	}
	return nil
}

// The write lock spans the sink call so ResolveRegion never sees an unaudited replica.
func (k *KeyRing) recordReplica(ctx context.Context, tenant string, b *binding, region Region) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if cur, ok := k.bindings[tenant]; !ok || cur != b {
		return core.New(core.RESIDENCY_VIOLATION, "residency: tenant key binding changed")
	}
	if _, already := b.Replicas[region]; already {
		return nil
	}
	ev := KeyReplicatedEvent{
		EventID:      k.newEventID(),
		TenantID:     tenant,
		KeyID:        b.KeyID,
		SourceRegion: b.PrimaryRegion.String(),
		TargetRegion: region.String(),
		Timestamp:    k.clock(),
	}
	if err := k.sink.OnKeyReplicated(ctx, ev); err != nil {
		return err
	}
	b.Replicas[region] = struct{}{}
	return nil
}

func (k *KeyRing) publishDeny(ctx context.Context, dec Decision, opErrMsg string) error {
	ev := NewResidencyDecisionEvent(k.newEventID(), dec, k.clock())
	if sinkErr := k.sink.OnDecision(ctx, ev); sinkErr != nil {
		// Still RESIDENCY_VIOLATION on sink failure so the caller blocks.
		return errors.Join(
			core.New(core.RESIDENCY_VIOLATION, opErrMsg),
			sinkErr,
		)
	}
	return core.New(core.RESIDENCY_VIOLATION, opErrMsg)
}

func (k *KeyRing) Locator(ctx context.Context, tenant string) (KeyLocator, error) {
	if strings.TrimSpace(tenant) == "" {
		return KeyLocator{}, core.New(core.INVALID_QUERY, "keyring: empty tenant")
	}
	if err := ctxErr(ctx); err != nil {
		return KeyLocator{}, err
	}
	k.mu.RLock()
	b, ok := k.bindings[tenant]
	if !ok {
		k.mu.RUnlock()
		return KeyLocator{}, core.New(core.SOURCE_NOT_FOUND,
			"keyring: no binding for tenant")
	}
	loc := KeyLocator{
		Tenant:        tenant,
		PrimaryRegion: b.PrimaryRegion,
		KeyID:         b.KeyID,
		Replicas:      make([]Region, 0, len(b.Replicas)),
	}
	for r := range b.Replicas {
		loc.Replicas = append(loc.Replicas, r)
	}
	k.mu.RUnlock()
	sort.Slice(loc.Replicas, func(i, j int) bool { return loc.Replicas[i] < loc.Replicas[j] })
	return loc, nil
}

func (k *KeyRing) ResolveRegion(ctx context.Context, tenant string, region Region) (string, error) {
	if strings.TrimSpace(tenant) == "" {
		return "", core.New(core.INVALID_QUERY, "keyring: empty tenant")
	}
	if err := region.Validate(); err != nil {
		return "", err
	}
	if err := ctxErr(ctx); err != nil {
		return "", err
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	b, ok := k.bindings[tenant]
	if !ok {
		return "", core.New(core.SOURCE_NOT_FOUND, "keyring: no binding for tenant")
	}
	if region == b.PrimaryRegion {
		return b.KeyID, nil
	}
	if _, ok := b.Replicas[region]; ok {
		return b.KeyID, nil
	}
	return "", core.New(core.RESIDENCY_VIOLATION,
		"keyring: region has no CMK replica for tenant")
}

// Empty tenant is INVALID_QUERY rather than a silent no-op.
func (k *KeyRing) Unbind(ctx context.Context, tenant string) error {
	if strings.TrimSpace(tenant) == "" {
		return core.New(core.INVALID_QUERY, "keyring: empty tenant")
	}
	if err := ctxErr(ctx); err != nil {
		return err
	}
	k.mu.Lock()
	delete(k.bindings, tenant)
	k.mu.Unlock()
	return nil
}
