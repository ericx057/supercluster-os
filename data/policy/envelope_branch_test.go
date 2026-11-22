package policy

import (
	"crypto/ed25519"
	"errors"
	"strings"
	"testing"
)

func TestEnvelope_Canonicalise_MalformedYAML_Errors(t *testing.T) {
	_, err := Canonicalise([]byte("schema_version: 1\nagents: [unbalanced"))
	if err == nil {
		t.Fatal("expected canonicalise error on malformed yaml")
	}
}

func TestEnvelope_ParseAndVerify_NilRegistry(t *testing.T) {
	canon, _ := Canonicalise([]byte(envelopeFixtureYAML))
	if _, err := ParseAndVerify(canon, []byte("sig"), "id", "t", "r", "v", nil, true); err == nil {
		t.Fatal("expected error for nil registry")
	}
}

func TestEnvelope_ParseAndVerify_SignatureInvalid_Sentinel(t *testing.T) {
	pub, _ := genEd25519(t)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)

	canon, _ := Canonicalise([]byte(envelopeFixtureYAML))
	bogus := make([]byte, ed25519.SignatureSize)

	_, err := ParseAndVerify(canon, bogus, "op-1", "t", "r", "v", reg, true)
	if !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("expected ErrSignatureInvalid; got %v", err)
	}
}

func TestEnvelope_ParseAndVerify_InvalidPolicyBody(t *testing.T) {
	pub, priv := genEd25519(t)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)

	bad := []byte("agents: {}\n")
	canon, err := Canonicalise(bad)
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := Sign(canon, priv)

	_, err = ParseAndVerify(canon, sig, "op-1", "t", "r", "v", reg, true)
	if err == nil || !strings.Contains(err.Error(), "parse") {
		t.Fatalf("expected parse-wrapped error; got %v", err)
	}
}

func TestEnvelope_ParseAndVerify_InactiveSigner_Sentinel(t *testing.T) {
	pub, priv := genEd25519(t)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	reg.Deactivate("op-1")

	canon, _ := Canonicalise([]byte(envelopeFixtureYAML))
	sig := Sign(canon, priv)

	_, err := ParseAndVerify(canon, sig, "op-1", "t", "r", "v", reg, true)
	if !errors.Is(err, ErrInactiveSigner) {
		t.Fatalf("expected ErrInactiveSigner; got %v", err)
	}
}

func TestEnvelope_KeyRegistry_DeactivateUnknown_NoOp(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	reg.Deactivate("missing")
	if _, _, ok := reg.Lookup("missing"); ok {
		t.Fatal("expected missing key to remain absent after Deactivate")
	}
}

func TestEnvelope_SortNode_NilSafe(t *testing.T) {
	sortNode(nil)
}

func TestEnvelope_Canonicalise_Idempotent(t *testing.T) {
	canon1, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	canon2, err := Canonicalise(canon1)
	if err != nil {
		t.Fatalf("Canonicalise(canon1): %v", err)
	}
	if string(canon1) != string(canon2) {
		t.Fatal("Canonicalise should be idempotent")
	}
}
