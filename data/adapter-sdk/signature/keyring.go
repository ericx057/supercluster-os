package signature

import (
	"crypto/ed25519"
	"errors"
	"regexp"
	"sort"
	"sync"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// KeyID must match keyIDPattern so IDs are safe to print in logs and UIs.
type KeyID string

var keyIDPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)

// Plain sentinels rather than *core.Error: these are operator configuration mistakes.
var (
	ErrKeyExists    = errors.New("signature: key already in ring")
	ErrKeyNotFound  = errors.New("signature: key not in ring")
	ErrBadKeyID     = errors.New("signature: key id malformed")
	ErrBadPublicKey = errors.New("signature: public key length must equal ed25519.PublicKeySize")
)

// KeyRing.Verify checks only the key named by sig.KeyID, so a signature cannot
// re-bind to a different key during rotation.
type KeyRing struct {
	mu   sync.RWMutex
	keys map[KeyID]ed25519.PublicKey
}

func NewKeyRing() *KeyRing {
	return &KeyRing{
		keys: make(map[KeyID]ed25519.PublicKey),
	}
}

func (r *KeyRing) Add(id KeyID, pub ed25519.PublicKey) error {
	if !keyIDPattern.MatchString(string(id)) {
		return ErrBadKeyID
	}
	// ed25519.Verify panics on a wrong-length key.
	if len(pub) != ed25519.PublicKeySize {
		return ErrBadPublicKey
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Never overwrite: silent replacement would let a stolen credential swap a trusted key.
	if _, exists := r.keys[id]; exists {
		return ErrKeyExists
	}
	keyCopy := make(ed25519.PublicKey, len(pub))
	copy(keyCopy, pub)
	r.keys[id] = keyCopy
	return nil
}

func (r *KeyRing) Remove(id KeyID) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.keys[id]; !exists {
		return ErrKeyNotFound
	}
	delete(r.keys, id)
	return nil
}

func (r *KeyRing) List() []KeyID {
	r.mu.RLock()
	defer r.mu.RUnlock()

	ids := make([]KeyID, 0, len(r.keys))
	for id := range r.keys {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		return ids[i] < ids[j]
	})
	return ids
}

// The lock is released before the crypto check so revocation never waits on in-flight verifies.
func (r *KeyRing) Verify(module []byte, sig Signature) error {
	r.mu.RLock()
	if len(r.keys) == 0 {
		r.mu.RUnlock()
		return core.New(core.SIGNATURE_REJECTED, "empty key ring")
	}
	rawPub, ok := r.keys[sig.KeyID]
	if !ok {
		r.mu.RUnlock()
		return core.New(core.SIGNATURE_REJECTED, "unknown key id")
	}
	pub := make(ed25519.PublicKey, len(rawPub))
	copy(pub, rawPub)
	r.mu.RUnlock()

	return Verify(pub, module, sig)
}
