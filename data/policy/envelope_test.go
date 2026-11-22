package policy

import (
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
)

const envelopeFixtureYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

func genEd25519(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	return pub, priv
}

func TestEnvelope_RoundTrip_VerifyValidSignature(t *testing.T) {
	pub, priv := genEd25519(t)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)

	canon, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := Sign(canon, priv)

	b, err := ParseAndVerify(canon, sig, "op-1", "acme", "finance_agent", "v1", reg, true)
	if err != nil {
		t.Fatalf("ParseAndVerify: %v", err)
	}
	if b == nil {
		t.Fatal("ParseAndVerify returned nil bundle")
	}
	if b.Tenant != "acme" || b.Role != "finance_agent" || b.Version != "v1" {
		t.Fatalf("bundle identity fields: %+v", b)
	}
	expectedSHA := ComputeSHA(canon)
	if b.SHA != expectedSHA {
		t.Fatalf("bundle SHA mismatch: got %x want %x", b.SHA, expectedSHA)
	}
}

func TestEnvelope_TamperedBytes_VerifyFails(t *testing.T) {
	pub, priv := genEd25519(t)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)

	canon, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := Sign(canon, priv)

	tampered := append([]byte(nil), canon...)
	tampered[len(tampered)/2] ^= 0xFF

	if _, err := ParseAndVerify(tampered, sig, "op-1", "acme", "finance_agent", "v1", reg, true); err == nil {
		t.Fatal("expected signature verification error, got nil")
	}
}

func TestEnvelope_UnknownSignerKey_Rejects(t *testing.T) {
	_, priv := genEd25519(t)
	reg := NewInMemoryKeyRegistry()

	canon, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := Sign(canon, priv)

	_, err = ParseAndVerify(canon, sig, "missing-key", "acme", "finance_agent", "v1", reg, true)
	if err == nil {
		t.Fatal("expected error for unknown signer key")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "unknown signer") {
		t.Fatalf("expected error to mention 'unknown signer'; got %v", err)
	}
}

func TestEnvelope_SHA_DeterministicAcrossRuntimes(t *testing.T) {
	canon, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	a := ComputeSHA(canon)
	b := ComputeSHA(canon)
	if a != b {
		t.Fatalf("ComputeSHA non-deterministic: %x vs %x", a, b)
	}
}

func TestEnvelope_Canonical_MapKeySortStable(t *testing.T) {
	a := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`
	b := `
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
schema_version: 1
`

	ca, err := Canonicalise([]byte(a))
	if err != nil {
		t.Fatalf("Canonicalise(a): %v", err)
	}
	cb, err := Canonicalise([]byte(b))
	if err != nil {
		t.Fatalf("Canonicalise(b): %v", err)
	}
	if string(ca) != string(cb) {
		t.Fatalf("canonical bytes differ:\nA=%s\nB=%s", ca, cb)
	}
}

func TestEnvelope_KeyRegistry_RotationSupported(t *testing.T) {
	pubOld, privOld := genEd25519(t)
	pubNew, privNew := genEd25519(t)

	reg := NewInMemoryKeyRegistry()
	reg.Register("op-old", pubOld)
	reg.Register("op-new", pubNew)

	canon, err := Canonicalise([]byte(envelopeFixtureYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}

	sigOld := Sign(canon, privOld)
	sigNew := Sign(canon, privNew)

	reg.Deactivate("op-old")
	if _, err := ParseAndVerify(canon, sigOld, "op-old", "acme", "finance_agent", "v1", reg, false); err != nil {
		t.Fatalf("historical inactive-key bundle should still verify: %v", err)
	}
	if _, err := ParseAndVerify(canon, sigOld, "op-old", "acme", "finance_agent", "v1", reg, true); err == nil {
		t.Fatal("expected requireActive=true to reject inactive signer")
	}

	if _, err := ParseAndVerify(canon, sigNew, "op-new", "acme", "finance_agent", "v2", reg, true); err != nil {
		t.Fatalf("new bundle signed with active key should verify: %v", err)
	}
}
