package audit

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var ErrEnvelopeMACInvalid = errors.New("audit: envelope MAC verification failed")

const minSignerKeyBytes = 32

// Domain tags for the optional MAC suffixes; changing any byte breaks every existing MAC.
const (
	macTagSchemaV4  = "schemav4"
	macTagLineageV1 = "lineagev1"
	macTagOwnerV1   = "ownerv1"
	macTagChainV1   = "chainv1"
)

type EnvelopeSigner interface {
	Sign(env Envelope) ([]byte, error)
}

type EnvelopeVerifier interface {
	Verify(env Envelope) error
}

type HMACEnvelopeSigner struct {
	key []byte
}

func NewHMACEnvelopeSigner(key []byte) *HMACEnvelopeSigner {
	if len(key) < minSignerKeyBytes {
		panic("audit: NewHMACEnvelopeSigner requires a key of at least 32 bytes")
	}
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)
	return &HMACEnvelopeSigner{key: keyCopy}
}

func (s *HMACEnvelopeSigner) Sign(env Envelope) ([]byte, error) {
	mac := hmac.New(sha256.New, s.key)
	canonicalizeEnvelope(mac, env)
	return mac.Sum(nil), nil
}

func (s *HMACEnvelopeSigner) Verify(env Envelope) error {
	if len(env.MAC) == 0 {
		return core.Wrap(core.INTERNAL_ERROR, ErrEnvelopeMACInvalid,
			core.Field{Key: "reason", Value: "missing_mac"})
	}
	mac := hmac.New(sha256.New, s.key)
	canonicalizeEnvelope(mac, env)
	if !hmac.Equal(env.MAC, mac.Sum(nil)) {
		return core.Wrap(core.INTERNAL_ERROR, ErrEnvelopeMACInvalid,
			core.Field{Key: "reason", Value: "mac_mismatch"})
	}
	return nil
}

// Every variable-length field is length-prefixed so adjacent fields cannot collide.
// Each optional suffix is domain-tagged and written only when set, so older MACs keep verifying.
func canonicalizeEnvelope(w interface {
	Write([]byte) (int, error)
}, env Envelope) {
	writeLenString(w, env.Topic)
	writeLenString(w, env.Tenant)
	writeLenBytes(w, env.Payload)
	writeLenBytes(w, env.WrappedDEK)
	var ts [8]byte
	binary.LittleEndian.PutUint64(ts[:], uint64(env.Timestamp.UnixNano()))
	_, _ = w.Write(ts[:])
	if env.AgentID != "" || env.ParentWorkflow != "" {
		_, _ = w.Write([]byte(macTagSchemaV4))
		writeLenString(w, env.AgentID)
		writeLenString(w, env.ParentWorkflow)
	}
	if env.ParentAgentID != "" || env.RootAgentID != "" {
		_, _ = w.Write([]byte(macTagLineageV1))
		writeLenString(w, env.ParentAgentID)
		writeLenString(w, env.RootAgentID)
	}
	if env.OwnerUserID != "" {
		_, _ = w.Write([]byte(macTagOwnerV1))
		writeLenString(w, env.OwnerUserID)
	}
	// The chain link must stay last so it closes the signed stream.
	if env.Writer != "" {
		_, _ = w.Write([]byte(macTagChainV1))
		writeLenString(w, env.Writer)
		var seq [8]byte
		binary.LittleEndian.PutUint64(seq[:], env.Seq)
		_, _ = w.Write(seq[:])
		writeLenBytes(w, env.Prev)
	}
}

func writeLenString(w interface {
	Write([]byte) (int, error)
}, s string) {
	var prefix [lenPrefixBytes]byte
	binary.LittleEndian.PutUint64(prefix[:], uint64(len(s)))
	_, _ = w.Write(prefix[:])
	_, _ = w.Write([]byte(s))
}

func writeLenBytes(w interface {
	Write([]byte) (int, error)
}, b []byte) {
	var prefix [lenPrefixBytes]byte
	binary.LittleEndian.PutUint64(prefix[:], uint64(len(b)))
	_, _ = w.Write(prefix[:])
	_, _ = w.Write(b)
}

type SignedSink struct {
	inner    ChainSink
	verifier EnvelopeVerifier
}

func NewSignedSink(inner ChainSink, verifier EnvelopeVerifier) *SignedSink {
	if inner == nil {
		panic("audit: NewSignedSink requires non-nil inner ChainSink")
	}
	if verifier == nil {
		panic("audit: NewSignedSink requires non-nil EnvelopeVerifier")
	}
	return &SignedSink{inner: inner, verifier: verifier}
}

func (s *SignedSink) Append(ctx context.Context, env Envelope) error {
	if err := s.verifier.Verify(env); err != nil {
		return err
	}
	return s.inner.Append(ctx, env)
}
