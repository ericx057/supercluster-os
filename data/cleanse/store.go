package cleanse

import (
	"context"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Version int64

func NewVersion(n int64) (Version, error) {
	if n <= 0 {
		return 0, core.New(core.INVALID_QUERY, "cleanse: version must be positive")
	}
	return Version(n), nil
}

func (v Version) Int64() int64   { return int64(v) }
func (v Version) String() string { return strconv.FormatInt(int64(v), 10) }

type VersionedRuleset struct {
	Tenant    string
	Version   Version
	Ruleset   Ruleset
	CreatedAt time.Time
	Sig       []byte
}

type Store interface {
	Put(ctx context.Context, vr VersionedRuleset) (VersionedRuleset, error)
	Get(ctx context.Context, tenant, name string) (VersionedRuleset, error)
	GetVersion(ctx context.Context, tenant, name string, v Version) (VersionedRuleset, error)
	List(ctx context.Context, tenant string) ([]VersionedRuleset, error)
	Revoke(ctx context.Context, tenant, name string) error
}

type memEntry struct {
	tenant   string
	versions map[Version]VersionedRuleset
	latest   Version
	revoked  bool
}

type MemoryStore struct {
	mu      sync.RWMutex
	entries map[string]*memEntry
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{entries: map[string]*memEntry{}}
}

func memKey(tenant, name string) string { return tenant + "\x00" + name }

func (m *MemoryStore) Put(_ context.Context, vr VersionedRuleset) (VersionedRuleset, error) {
	if vr.Tenant == "" {
		return VersionedRuleset{}, core.New(core.INVALID_QUERY, "cleanse: store put empty tenant")
	}
	if vr.Ruleset.Name == "" {
		return VersionedRuleset{}, core.New(core.INVALID_QUERY, "cleanse: store put empty name")
	}
	if vr.Version <= 0 {
		return VersionedRuleset{}, core.New(core.INVALID_QUERY, "cleanse: store put invalid version")
	}
	if vr.CreatedAt.IsZero() {
		vr.CreatedAt = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := memKey(vr.Tenant, vr.Ruleset.Name)
	e := m.entries[k]
	if e == nil {
		e = &memEntry{tenant: vr.Tenant, versions: map[Version]VersionedRuleset{}}
		m.entries[k] = e
	}
	if _, exists := e.versions[vr.Version]; exists {
		return VersionedRuleset{}, core.New(core.INVALID_QUERY, "cleanse: store version already set")
	}
	stored := cloneVersionedRuleset(vr)
	e.versions[vr.Version] = stored
	if vr.Version > e.latest {
		e.latest = vr.Version
	}
	e.revoked = false
	return cloneVersionedRuleset(stored), nil
}

func (m *MemoryStore) Get(_ context.Context, tenant, name string) (VersionedRuleset, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e := m.entries[memKey(tenant, name)]
	if e == nil || e.revoked {
		return VersionedRuleset{}, core.New(core.SCHEMA_NOT_FOUND, "cleanse: ruleset not found")
	}
	return cloneVersionedRuleset(e.versions[e.latest]), nil
}

func (m *MemoryStore) GetVersion(_ context.Context, tenant, name string, v Version) (VersionedRuleset, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e := m.entries[memKey(tenant, name)]
	if e == nil {
		return VersionedRuleset{}, core.New(core.SCHEMA_NOT_FOUND, "cleanse: ruleset not found")
	}
	vr, ok := e.versions[v]
	if !ok {
		return VersionedRuleset{}, core.New(core.SCHEMA_NOT_FOUND, "cleanse: ruleset version not found")
	}
	return cloneVersionedRuleset(vr), nil
}

func (m *MemoryStore) List(_ context.Context, tenant string) ([]VersionedRuleset, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []VersionedRuleset
	for _, e := range m.entries {
		if e.revoked {
			continue
		}
		if tenant != "" && e.tenant != tenant {
			continue
		}
		out = append(out, cloneVersionedRuleset(e.versions[e.latest]))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Tenant != out[j].Tenant {
			return out[i].Tenant < out[j].Tenant
		}
		return out[i].Ruleset.Name < out[j].Ruleset.Name
	})
	return out, nil
}

func cloneVersionedRuleset(vr VersionedRuleset) VersionedRuleset {
	cp := vr
	if vr.Sig != nil {
		cp.Sig = append([]byte(nil), vr.Sig...)
	}
	if vr.Ruleset.AvailableTo != nil {
		cp.Ruleset.AvailableTo = append([]string(nil), vr.Ruleset.AvailableTo...)
	}
	if vr.Ruleset.Rules != nil {
		cp.Ruleset.Rules = make([]Rule, len(vr.Ruleset.Rules))
		for i, r := range vr.Ruleset.Rules {
			rc := r
			if r.Ops != nil {
				rc.Ops = append([]string(nil), r.Ops...)
			}
			if r.Params != nil {
				rc.Params = make(map[string]string, len(r.Params))
				for k, v := range r.Params {
					rc.Params[k] = v
				}
			}
			cp.Ruleset.Rules[i] = rc
		}
	}
	return cp
}

func (m *MemoryStore) Revoke(_ context.Context, tenant, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entries[memKey(tenant, name)]
	if e == nil {
		return core.New(core.SCHEMA_NOT_FOUND, "cleanse: ruleset not found")
	}
	e.revoked = true
	return nil
}
