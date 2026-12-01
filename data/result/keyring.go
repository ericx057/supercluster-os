package result

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	// Full 256-bit output; truncating below 128 bits invites birthday collisions.
	hashHexLen = 64

	// Shorter HMAC keys admit brute-force preimage attacks on hashed PII.
	minKeyBytes = 32
)

// Prior versions stay live so in-flight streams keep hashing with the version they started on.
type Keyring interface {
	Hash(tenant string, value []byte) (string, error)
	HashAt(tenant string, version int, value []byte) (string, error)
	CurrentVersion(tenant string) (int, error)
	Rotate(tenant string, key []byte) (int, error)
}

// Carries no key material, so it is safe to write to the audit chain.
type RotationEvent struct {
	Tenant     string
	OldVersion int
	NewVersion int
	At         time.Time
}

// Runs synchronously under the keyring lock, so the event reaches audit before the key is
// visible. Must not call back into the keyring; a panic aborts the rotation.
type RotationEmitter func(RotationEvent)

type tenantKeys struct {
	mu      sync.RWMutex
	current int
	keys    [][]byte
}

// The zero value rejects every call. Outside go test it requires SUPERCLUSTER_ALLOW_MEMORY_KEYRING=1.
type MemoryKeyring struct {
	mu      sync.RWMutex
	tenants map[string]*tenantKeys
	emit    RotationEmitter
	now     func() time.Time
}

// It starts with no key, so its hashes differ across restarts and replicas; production
// uses NewConfiguredKeyring.
func NewMemoryKeyring(emit RotationEmitter) *MemoryKeyring {
	if !testing.Testing() && os.Getenv("SUPERCLUSTER_ALLOW_MEMORY_KEYRING") != "1" {
		panic("data/result: an empty MemoryKeyring is not production-safe; seed one with NewConfiguredKeyring (REDACTION_KEYS) or set SUPERCLUSTER_ALLOW_MEMORY_KEYRING=1 to acknowledge")
	}
	return unseededKeyring(emit)
}

// keys is oldest-first: keys[0] is version 1, the last is current. Reversing it would
// re-hash everything under a retired key. Each key must be at least minKeyBytes.
func NewConfiguredKeyring(tenant string, keys [][]byte, emit RotationEmitter) (*MemoryKeyring, error) {
	if tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "redaction_keyring_no_tenant")
	}
	if len(keys) == 0 {
		return nil, core.New(core.INVALID_QUERY, "redaction_keyring_no_keys")
	}
	k := unseededKeyring(emit)
	for _, key := range keys {
		if _, err := k.Rotate(tenant, key); err != nil {
			return nil, err
		}
	}
	return k, nil
}

func unseededKeyring(emit RotationEmitter) *MemoryKeyring {
	return &MemoryKeyring{
		tenants: make(map[string]*tenantKeys),
		emit:    emit,
		now:     time.Now,
	}
}

// The tenant is mixed into the input so tenants sharing key bytes still hash differently.
func (k *MemoryKeyring) Hash(tenant string, value []byte) (string, error) {
	if k.tenants == nil {
		return "", core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	tk := k.lookupTenant(tenant)
	if tk == nil {
		return "", core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	tk.mu.RLock()
	defer tk.mu.RUnlock()
	return computeHash(tk.keys[tk.current-1], tenant, value), nil
}

func (k *MemoryKeyring) HashAt(tenant string, version int, value []byte) (string, error) {
	if k.tenants == nil {
		return "", core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	tk := k.lookupTenant(tenant)
	if tk == nil {
		return "", core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	tk.mu.RLock()
	defer tk.mu.RUnlock()
	if version <= 0 || version > len(tk.keys) {
		return "", core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	return computeHash(tk.keys[version-1], tenant, value), nil
}

func (k *MemoryKeyring) CurrentVersion(tenant string) (int, error) {
	if k.tenants == nil {
		return 0, core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	tk := k.lookupTenant(tenant)
	if tk == nil {
		return 0, core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	tk.mu.RLock()
	defer tk.mu.RUnlock()
	return tk.current, nil
}

// The audit event is emitted before the key becomes visible; a panic leaves the pre-rotate state.
func (k *MemoryKeyring) Rotate(tenant string, key []byte) (int, error) {
	if k.tenants == nil {
		return 0, core.New(core.INTERNAL_ERROR, "redaction_key_missing")
	}
	if len(key) < minKeyBytes {
		return 0, core.New(core.INVALID_QUERY, "redaction_key_too_short")
	}
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)

	tk, created := k.getOrCreateTenant(tenant, keyCopy)
	if created {
		return 1, nil
	}

	tk.mu.Lock()
	defer tk.mu.Unlock()
	old := tk.current
	newVersion := old + 1
	if k.emit != nil {
		k.emit(RotationEvent{Tenant: tenant, OldVersion: old, NewVersion: newVersion, At: k.now()})
	}
	tk.keys = append(tk.keys, keyCopy)
	tk.current = newVersion
	return newVersion, nil
}

func (k *MemoryKeyring) getOrCreateTenant(tenant string, keyCopy []byte) (*tenantKeys, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	tk, ok := k.tenants[tenant]
	if ok {
		return tk, false
	}
	if k.emit != nil {
		k.emit(RotationEvent{Tenant: tenant, OldVersion: 0, NewVersion: 1, At: k.now()})
	}
	tk = &tenantKeys{keys: [][]byte{keyCopy}, current: 1}
	k.tenants[tenant] = tk
	return tk, true
}

func (k *MemoryKeyring) lookupTenant(tenant string) *tenantKeys {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.tenants[tenant]
}

// The 0x00 separator prevents prefix collisions across tenants.
func computeHash(key []byte, tenant string, value []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(tenant))
	mac.Write([]byte{0x00})
	mac.Write(value)
	return hex.EncodeToString(mac.Sum(nil))[:hashHexLen]
}
