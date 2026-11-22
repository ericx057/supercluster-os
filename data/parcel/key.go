package parcel

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
)

const keySize = 32

var ErrInvalidKeySize = errors.New("parcel: seal key must be exactly 32 bytes")

type Sealer struct {
	key []byte
}

func NewSealer(key []byte) (*Sealer, error) {
	if len(key) != keySize {
		return nil, ErrInvalidKeySize
	}
	keyCopy := make([]byte, keySize)
	copy(keyCopy, key)
	return &Sealer{key: keyCopy}, nil
}

const keyIDInfo = "parcel-seal-key-id"

const keyIDBytes = 8

// KeyID is a derived, non-secret fingerprint for comparing replicas' keys in logs.
func (s *Sealer) KeyID() string {
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(keyIDInfo))
	return hex.EncodeToString(mac.Sum(nil)[:keyIDBytes])
}

// Value receiver so both Sealer and *Sealer redact the key under %v.
func (s Sealer) String() string { return "parcel.Sealer" }
