package residency

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	audit "github.com/ericx057/supercluster-dataplane/data/audit"
)

const defaultKMSTimeout = 5 * time.Second

const aes256KeyBytes = 32

// Implementations must honour ctx and must not retain dek or wrapped after returning.
type KMSProvider interface {
	Wrap(ctx context.Context, keyID string, dek []byte) ([]byte, error)
	Unwrap(ctx context.Context, keyID string, wrapped []byte) ([]byte, error)
}

// Scoped to one (tenant, region) because audit.MasterKey takes no context.
type KMSMasterKey struct {
	keyring  *KeyRing
	provider KMSProvider
	tenant   string
	region   Region
	timeout  time.Duration
}

var _ audit.MasterKey = (*KMSMasterKey)(nil)

type KMSMasterKeyOption func(*KMSMasterKey) error

// Zero or negative is rejected so the deadline cannot be disabled.
func WithKMSTimeout(d time.Duration) KMSMasterKeyOption {
	return func(m *KMSMasterKey) error {
		if d <= 0 {
			return core.New(core.INVALID_QUERY, "kms: non-positive timeout")
		}
		m.timeout = d
		return nil
	}
}

func NewKMSMasterKey(kr *KeyRing, provider KMSProvider, tenant string, region Region, opts ...KMSMasterKeyOption) (*KMSMasterKey, error) {
	if kr == nil {
		return nil, core.New(core.INVALID_QUERY, "kms: nil keyring")
	}
	if provider == nil {
		return nil, core.New(core.INVALID_QUERY, "kms: nil provider")
	}
	if strings.TrimSpace(tenant) == "" {
		return nil, core.New(core.INVALID_QUERY, "kms: empty tenant")
	}
	if err := region.Validate(); err != nil {
		return nil, err
	}
	m := &KMSMasterKey{
		keyring:  kr,
		provider: provider,
		tenant:   tenant,
		region:   region,
		timeout:  defaultKMSTimeout,
	}
	for _, opt := range opts {
		if err := opt(m); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func (m *KMSMasterKey) Wrap(dek []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()
	keyID, err := m.keyring.ResolveRegion(ctx, m.tenant, m.region)
	if err != nil {
		return nil, err
	}
	return m.provider.Wrap(ctx, keyID, dek)
}

// A foreign tenant's DEK resolves to a different CMK and fails GCM authentication.
func (m *KMSMasterKey) Unwrap(wrapped []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()
	keyID, err := m.keyring.ResolveRegion(ctx, m.tenant, m.region)
	if err != nil {
		return nil, err
	}
	return m.provider.Unwrap(ctx, keyID, wrapped)
}

// Not for production. keyID is the GCM AAD, so a wrapped form cannot open under another key.
type StaticKMSProvider struct {
	mu   sync.RWMutex
	keys map[string][]byte
}

func NewStaticKMSProvider() *StaticKMSProvider {
	return &StaticKMSProvider{keys: make(map[string][]byte)}
}

// Re-registering an existing keyID is a no-op.
func (p *StaticKMSProvider) RegisterKey(keyID string) error {
	if strings.TrimSpace(keyID) == "" {
		return core.New(core.INVALID_QUERY, "kms: empty key_id")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.keys[keyID]; ok {
		return nil
	}
	key := make([]byte, aes256KeyBytes)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return fmt.Errorf("kms: entropy read: %w", err)
	}
	p.keys[keyID] = key
	return nil
}

// Layout: 12-byte nonce, then ciphertext and GCM tag.
func (p *StaticKMSProvider) Wrap(ctx context.Context, keyID string, dek []byte) ([]byte, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	key, err := p.lookup(keyID)
	if err != nil {
		return nil, err
	}
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("kms: nonce read: %w", err)
	}
	out := make([]byte, 0, len(nonce)+len(dek)+gcm.Overhead())
	out = append(out, nonce...)
	out = gcm.Seal(out, nonce, dek, []byte(keyID))
	return out, nil
}

func (p *StaticKMSProvider) Unwrap(ctx context.Context, keyID string, wrapped []byte) ([]byte, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	key, err := p.lookup(keyID)
	if err != nil {
		return nil, err
	}
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	if len(wrapped) < gcm.NonceSize() {
		return nil, errors.New("kms: wrapped form too short")
	}
	nonce := wrapped[:gcm.NonceSize()]
	ciphertext := wrapped[gcm.NonceSize():]
	return gcm.Open(nil, nonce, ciphertext, []byte(keyID))
}

func (p *StaticKMSProvider) lookup(keyID string) ([]byte, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	key, ok := p.keys[keyID]
	if !ok {
		return nil, fmt.Errorf("kms: unknown key_id %q", keyID)
	}
	out := make([]byte, len(key))
	copy(out, key)
	return out, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("kms: aes: %w", err)
	}
	return cipher.NewGCM(block)
}
