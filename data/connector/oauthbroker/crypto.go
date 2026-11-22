package oauthbroker

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
)

var errKeySize = errors.New("oauthbroker: KEK must be 32 bytes (AES-256)")

const aes256KeyBytes = 32

// Keyring ciphertext: magic | version | keyID length | keyID | nonce | sealed; the header is the AAD.
const (
	ciphertextMagic   = "SCOA"
	ciphertextVersion = 1
	headerFixedBytes  = len(ciphertextMagic) + 2
	maxKeyIDBytes     = 255
	gcmNonceBytes     = 12
	gcmTagBytes       = 16
)

func seal(key, plaintext []byte) ([]byte, error) {
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plaintext, nil), nil
}

func open(key, ciphertext []byte) ([]byte, error) {
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	nonceSize := gcm.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, errors.New("oauthbroker: ciphertext too short")
	}
	nonce, sealed := ciphertext[:nonceSize], ciphertext[nonceSize:]
	return gcm.Open(nil, nonce, sealed, nil)
}

type tokenKeyring struct {
	active string
	keys   map[string][]byte
	legacy string
}

func newTokenKeyring(active string, keys map[string][]byte, legacy string) (*tokenKeyring, error) {
	copied := make(map[string][]byte, len(keys))
	for id, key := range keys {
		if len(id) == 0 || len(id) > maxKeyIDBytes || len(key) != aes256KeyBytes {
			return nil, errors.New("oauthbroker: invalid keyring entry")
		}
		copied[id] = append([]byte(nil), key...)
	}
	if copied[active] == nil || (legacy != "" && copied[legacy] == nil) {
		return nil, errors.New("oauthbroker: active or legacy key missing")
	}
	return &tokenKeyring{active: active, keys: copied, legacy: legacy}, nil
}

func (r *tokenKeyring) seal(plaintext []byte) ([]byte, error) {
	gcm, err := newGCM(r.keys[r.active])
	if err != nil {
		return nil, err
	}
	header := append([]byte(ciphertextMagic), ciphertextVersion, byte(len(r.active)))
	header = append(header, r.active...)
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(append(append([]byte(nil), header...), nonce...), nonce, plaintext, header), nil
}

func (r *tokenKeyring) open(ciphertext []byte) ([]byte, error) {
	if r.legacy != "" {
		if plaintext, err := open(r.keys[r.legacy], ciphertext); err == nil {
			return plaintext, nil
		}
	}
	magicLen := len(ciphertextMagic)
	if len(ciphertext) < headerFixedBytes || string(ciphertext[:magicLen]) != ciphertextMagic || ciphertext[magicLen] != ciphertextVersion {
		return nil, errors.New("oauthbroker: invalid ciphertext version")
	}
	keyIDLen := int(ciphertext[magicLen+1])
	headerEnd := headerFixedBytes + keyIDLen
	nonceEnd := headerEnd + gcmNonceBytes
	if keyIDLen == 0 || len(ciphertext) < nonceEnd+gcmTagBytes {
		return nil, errors.New("oauthbroker: truncated ciphertext")
	}
	key := r.keys[string(ciphertext[headerFixedBytes:headerEnd])]
	if key == nil {
		return nil, errors.New("oauthbroker: unknown key ID")
	}
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, ciphertext[headerEnd:nonceEnd], ciphertext[nonceEnd:], ciphertext[:headerEnd])
}

func newGCM(key []byte) (cipher.AEAD, error) {
	// aes.NewCipher would silently accept a weaker 16- or 24-byte key.
	if len(key) != aes256KeyBytes {
		return nil, errKeySize
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
