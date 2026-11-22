package cleanse

import (
	"crypto/ed25519"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func sampleRuleset() Ruleset {
	return Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{
			{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim", "lowercase"}},
		},
		AvailableTo: []string{"steward", "admin"},
	}
}

func TestCanonicaliseDeterministic(t *testing.T) {
	a, err := Canonicalise(sampleRuleset())
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Canonicalise(sampleRuleset())
	if string(a) != string(b) {
		t.Error("canonical bytes must be deterministic")
	}
	rs2 := sampleRuleset()
	rs2.AvailableTo = []string{"admin", "steward"}
	c, _ := Canonicalise(rs2)
	if string(a) != string(c) {
		t.Error("AvailableTo ordering must not affect canonical bytes")
	}
}

func TestApprovalGateVerify(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	ring := signature.NewKeyRing()
	keyID := signature.KeyID("op-1")
	if err := ring.Add(keyID, pub); err != nil {
		t.Fatal(err)
	}
	gate, err := NewApprovalGate(ring)
	if err != nil {
		t.Fatal(err)
	}
	rs := sampleRuleset()
	canon, _ := Canonicalise(rs)
	app := Approval{
		Signature: signature.Signature{KeyID: keyID, Sig: ed25519.Sign(priv, canon)},
		Canonical: canon,
	}
	if err := gate.Verify(rs, app); err != nil {
		t.Fatalf("valid approval rejected: %v", err)
	}
	tampered := rs
	tampered.Rules = append([]Rule(nil), rs.Rules...)
	tampered.Rules[0].Ops = []string{"uppercase"}
	if err := gate.Verify(tampered, app); err == nil {
		t.Error("tampered ruleset must be rejected")
	}
}

func TestNewApprovalGateNilRing(t *testing.T) {
	if _, err := NewApprovalGate(nil); err == nil {
		t.Error("nil ring must be rejected")
	}
}

func TestApprovalGateBadSignatureMatchingCanonical(t *testing.T) {
	pub, _, _ := ed25519.GenerateKey(nil)
	ring := signature.NewKeyRing()
	if err := ring.Add(signature.KeyID("registered"), pub); err != nil {
		t.Fatal(err)
	}
	gate, _ := NewApprovalGate(ring)

	rs := sampleRuleset()
	canon, _ := Canonicalise(rs)

	_, roguePriv, _ := ed25519.GenerateKey(nil)
	app := Approval{
		Signature: signature.Signature{KeyID: signature.KeyID("unregistered"), Sig: ed25519.Sign(roguePriv, canon)},
		Canonical: canon,
	}
	err := gate.Verify(rs, app)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("bad signature with matching canonical: want CLEANSE_RULE_INVALID, got %v", err)
	}
}
