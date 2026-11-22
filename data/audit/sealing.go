package audit

import (
	"context"
	"fmt"
)

func NewCipherEncryptor(mek MasterKey) (Encryptor, error) {
	return newCipherEncryptor(mek)
}

// Encrypt-then-MAC: the MAC covers the ciphertext and wrapped DEK, and any
// encrypt or sign failure fails the Append rather than shipping an unsealed record.
type SealingSink struct {
	inner  ChainSink
	enc    Encryptor
	signer EnvelopeSigner
}

func NewSealingSink(inner ChainSink, enc Encryptor, signer EnvelopeSigner) *SealingSink {
	if inner == nil {
		panic("audit: NewSealingSink requires non-nil inner ChainSink")
	}
	if enc == nil {
		panic("audit: NewSealingSink requires non-nil Encryptor")
	}
	if signer == nil {
		panic("audit: NewSealingSink requires non-nil EnvelopeSigner")
	}
	return &SealingSink{inner: inner, enc: enc, signer: signer}
}

func (s *SealingSink) Append(ctx context.Context, env Envelope) error {
	ciphertext, wrappedDEK, err := s.enc.EncryptEvent(ctx, env.Tenant, env.Payload)
	if err != nil {
		return fmt.Errorf("audit: seal encrypt: %w", err)
	}
	env.Payload = ciphertext
	env.WrappedDEK = wrappedDEK
	mac, err := s.signer.Sign(env)
	if err != nil {
		return fmt.Errorf("audit: seal sign: %w", err)
	}
	env.MAC = mac
	return s.inner.Append(ctx, env)
}
