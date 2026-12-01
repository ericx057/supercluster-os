package parcel

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const wireVersion byte = Version

const versionPrefixLen = 1

// Every Open failure returns this one message; distinguishing them would be a decryption oracle.
const sealRejectedMessage = "parcel: seal rejected"

func (s *Sealer) Seal(p Parcel) (string, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	plaintext, err := p.Canonical()
	if err != nil {
		return "", err
	}

	gcm, err := s.gcm()
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}

	// The version byte is GCM additional data: readable before decryption, but authenticated.
	aad := []byte{wireVersion}
	out := make([]byte, 0, versionPrefixLen+len(nonce)+len(plaintext)+gcm.Overhead())
	out = append(out, wireVersion)
	out = append(out, nonce...)
	out = gcm.Seal(out, nonce, plaintext, aad)

	return base64.RawURLEncoding.EncodeToString(out), nil
}

const maxWireBytes = 256 << 10

func (s *Sealer) Open(wire string) (Parcel, error) {
	if len(wire) == 0 || len(wire) > maxWireBytes {
		return Parcel{}, sealRejected()
	}
	raw, err := base64.RawURLEncoding.DecodeString(wire)
	if err != nil {
		return Parcel{}, sealRejected()
	}

	gcm, err := s.gcm()
	if err != nil {
		return Parcel{}, sealRejected()
	}
	nonceSize := gcm.NonceSize()
	if len(raw) < versionPrefixLen+nonceSize {
		return Parcel{}, sealRejected()
	}
	if raw[0] != wireVersion {
		return Parcel{}, sealRejected()
	}

	aad := raw[:versionPrefixLen]
	nonce := raw[versionPrefixLen : versionPrefixLen+nonceSize]
	ciphertext := raw[versionPrefixLen+nonceSize:]

	plaintext, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return Parcel{}, sealRejected()
	}

	p, err := Decode(plaintext)
	if err != nil {
		return Parcel{}, sealRejected()
	}
	if err := p.Validate(); err != nil {
		return Parcel{}, sealRejected()
	}
	return p, nil
}

func (s *Sealer) gcm() (cipher.AEAD, error) {
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func sealRejected() error {
	return core.New(core.SIGNATURE_REJECTED, sealRejectedMessage)
}
