package audit

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"sync"
)

const (
	aes256KeyBytes = 32
	maxKeyIDLen    = 255

	// Keyring-wrapped DEK: "SCMK" | version | key ID length | key ID | nonce | sealed DEK.
	keyringMagic              = "SCMK"
	keyringVersion       byte = 1
	keyringVersionOffset      = 4
	keyringIDLenOffset        = 5
	keyringIDOffset           = 6
	gcmNonceBytes             = 12
	gcmTagBytes               = 16
)

type MasterKey interface {
	Wrap(dek []byte) ([]byte, error)
	Unwrap(wrapped []byte) ([]byte, error)
}

type staticMasterKey struct {
	key []byte
}

type staticMasterKeyring struct {
	active     string
	keys       map[string][]byte
	legacyKeys [][]byte
}

func NewStaticMasterKeyring(active string, keys map[string][]byte, legacy string) (MasterKey, error) {
	copied := make(map[string][]byte, len(keys))
	for id, key := range keys {
		if len(id) == 0 || len(id) > maxKeyIDLen || len(key) != aes256KeyBytes {
			return nil, errors.New("audit: invalid master keyring entry")
		}
		copied[id] = append([]byte(nil), key...)
	}
	if copied[active] == nil || (legacy != "" && copied[legacy] == nil) {
		return nil, errors.New("audit: active or legacy master key missing")
	}
	var legacyKeys [][]byte
	if legacy != "" {
		legacyKeys = append(legacyKeys, copied[legacy])
		for id, key := range copied {
			if id != legacy {
				legacyKeys = append(legacyKeys, key)
			}
		}
	}
	return &staticMasterKeyring{active: active, keys: copied, legacyKeys: legacyKeys}, nil
}

func (m *staticMasterKeyring) Wrap(dek []byte) ([]byte, error) {
	gcm, err := newAESGCM(m.keys[m.active])
	if err != nil {
		return nil, err
	}
	header := append(append([]byte(keyringMagic), keyringVersion, byte(len(m.active))), m.active...)
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(append(append([]byte(nil), header...), nonce...), nonce, dek, header), nil
}

func (m *staticMasterKeyring) Unwrap(wrapped []byte) ([]byte, error) {
	for _, key := range m.legacyKeys {
		legacy := staticMasterKey{key: key}
		if dek, err := legacy.Unwrap(wrapped); err == nil {
			return dek, nil
		}
	}
	hasKeyringHeader := len(wrapped) >= keyringIDOffset &&
		string(wrapped[:len(keyringMagic)]) == keyringMagic &&
		wrapped[keyringVersionOffset] == keyringVersion
	if !hasKeyringHeader {
		return nil, errors.New("audit: invalid wrapped DEK version")
	}
	idLen := int(wrapped[keyringIDLenOffset])
	idEnd := keyringIDOffset + idLen
	if idLen == 0 || len(wrapped) < idEnd+gcmNonceBytes+gcmTagBytes {
		return nil, ErrWrappedDEKTooShort
	}
	key := m.keys[string(wrapped[keyringIDOffset:idEnd])]
	if key == nil {
		return nil, errors.New("audit: unknown master key ID")
	}
	gcm, err := newAESGCM(key)
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, wrapped[idEnd:idEnd+gcmNonceBytes], wrapped[idEnd+gcmNonceBytes:], wrapped[:idEnd])
}

func NewStaticMasterKey(key []byte) MasterKey {
	if len(key) != aes256KeyBytes {
		panic("audit: NewStaticMasterKey requires a 32-byte key (AES-256)")
	}
	keyCopy := make([]byte, aes256KeyBytes)
	copy(keyCopy, key)
	return &staticMasterKey{key: keyCopy}
}

func (m *staticMasterKey) Wrap(dek []byte) ([]byte, error) {
	gcm, err := newAESGCM(m.key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	sealed := gcm.Seal(nil, nonce, dek, nil)
	out := make([]byte, 0, len(nonce)+len(sealed))
	out = append(out, nonce...)
	out = append(out, sealed...)
	return out, nil
}

func (m *staticMasterKey) Unwrap(wrapped []byte) ([]byte, error) {
	gcm, err := newAESGCM(m.key)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	if len(wrapped) < ns {
		return nil, ErrWrappedDEKTooShort
	}
	nonce := wrapped[:ns]
	sealed := wrapped[ns:]
	return gcm.Open(nil, nonce, sealed, nil)
}

type Encryptor interface {
	EncryptEvent(ctx context.Context, tenant string, plaintext []byte) (ciphertext []byte, wrappedDEK []byte, err error)
	DecryptEvent(ctx context.Context, tenant string, ciphertext []byte, wrappedDEK []byte) (plaintext []byte, err error)
	IsNoop() bool
}

var (
	ErrWrappedDEKTooShort = errors.New("audit: wrapped DEK shorter than nonce")
	ErrCiphertextTooShort = errors.New("audit: ciphertext shorter than nonce")
	ErrEmptyTenant        = errors.New("audit: empty tenant")
)

type noopEncryptor struct{}

func newNoopEncryptor() Encryptor { return noopEncryptor{} }

func (noopEncryptor) EncryptEvent(_ context.Context, _ string, plaintext []byte) ([]byte, []byte, error) {
	out := make([]byte, len(plaintext))
	copy(out, plaintext)
	return out, nil, nil
}

func (noopEncryptor) DecryptEvent(_ context.Context, _ string, ciphertext []byte, _ []byte) ([]byte, error) {
	out := make([]byte, len(ciphertext))
	copy(out, ciphertext)
	return out, nil
}

func (noopEncryptor) IsNoop() bool { return true }

type cipherEncryptor struct {
	mu      sync.Mutex
	mek     MasterKey
	deks    map[string][]byte
	wrapped map[string][]byte
}

func newCipherEncryptor(mek MasterKey) (Encryptor, error) {
	if mek == nil {
		return nil, errors.New("audit: newCipherEncryptor requires a non-nil MasterKey")
	}
	return &cipherEncryptor{
		mek:     mek,
		deks:    make(map[string][]byte),
		wrapped: make(map[string][]byte),
	}, nil
}

func (e *cipherEncryptor) getOrCreateDEK(tenant string) (dek, wrapped []byte, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if cached, ok := e.deks[tenant]; ok {
		return cached, e.wrapped[tenant], nil
	}
	dek = make([]byte, aes256KeyBytes)
	if _, err := rand.Read(dek); err != nil {
		return nil, nil, err
	}
	wrapped, err = e.mek.Wrap(dek)
	if err != nil {
		return nil, nil, err
	}
	wrappedCopy := make([]byte, len(wrapped))
	copy(wrappedCopy, wrapped)
	e.deks[tenant] = dek
	e.wrapped[tenant] = wrappedCopy
	return dek, wrappedCopy, nil
}

func (e *cipherEncryptor) EncryptEvent(ctx context.Context, tenant string, plaintext []byte) ([]byte, []byte, error) {
	if tenant == "" {
		return nil, nil, ErrEmptyTenant
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	dek, wrapped, err := e.getOrCreateDEK(tenant)
	if err != nil {
		return nil, nil, err
	}
	gcm, err := newAESGCM(dek)
	if err != nil {
		return nil, nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, err
	}
	sealed := gcm.Seal(nil, nonce, plaintext, []byte(tenant))
	out := make([]byte, 0, len(nonce)+len(sealed))
	out = append(out, nonce...)
	out = append(out, sealed...)
	wrappedCopy := make([]byte, len(wrapped))
	copy(wrappedCopy, wrapped)
	return out, wrappedCopy, nil
}

func (e *cipherEncryptor) DecryptEvent(ctx context.Context, tenant string, ciphertext []byte, wrappedDEK []byte) ([]byte, error) {
	if tenant == "" {
		return nil, ErrEmptyTenant
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dek, err := e.mek.Unwrap(wrappedDEK)
	if err != nil {
		return nil, err
	}
	gcm, err := newAESGCM(dek)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	if len(ciphertext) < ns {
		return nil, ErrCiphertextTooShort
	}
	nonce := ciphertext[:ns]
	sealed := ciphertext[ns:]
	return gcm.Open(nil, nonce, sealed, []byte(tenant))
}

func (*cipherEncryptor) IsNoop() bool { return false }

func newAESGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
