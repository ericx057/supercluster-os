package signature_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func generateKeypair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generateKeypair: %v", err)
	}
	return pub, priv
}

func signModule(t *testing.T, priv ed25519.PrivateKey, keyID signature.KeyID, module []byte) signature.Signature {
	t.Helper()
	raw := ed25519.Sign(priv, module)
	var sig [signature.SignatureSize]byte
	copy(sig[:], raw)
	return signature.Signature{
		KeyID: keyID,
		Sig:   sig[:],
	}
}

func TestVerifySignedModule(t *testing.T) {
	pub, priv := generateKeypair(t)
	module := []byte("hello wasm module bytes")
	sig := signModule(t, priv, "key-1", module)

	if err := signature.Verify(pub, module, sig); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestVerifyTamperedModuleRejected(t *testing.T) {
	pub, priv := generateKeypair(t)
	module := []byte("hello wasm module bytes")
	sig := signModule(t, priv, "key-1", module)

	tampered := make([]byte, len(module))
	copy(tampered, module)
	tampered[0] ^= 0xFF

	err := signature.Verify(pub, tampered, sig)
	if err == nil {
		t.Fatal("expected error for tampered module, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestVerifyTamperedSignatureRejected(t *testing.T) {
	pub, priv := generateKeypair(t)
	module := []byte("hello wasm module bytes")
	sig := signModule(t, priv, "key-1", module)

	badSig := make([]byte, len(sig.Sig))
	copy(badSig, sig.Sig)
	badSig[0] ^= 0xFF
	sig.Sig = badSig

	err := signature.Verify(pub, module, sig)
	if err == nil {
		t.Fatal("expected error for tampered signature, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestVerifyWrongKeyRejected(t *testing.T) {
	_, privA := generateKeypair(t)
	pubB, _ := generateKeypair(t)

	module := []byte("hello wasm module bytes")
	sig := signModule(t, privA, "key-a", module)

	err := signature.Verify(pubB, module, sig)
	if err == nil {
		t.Fatal("expected error when verifying with wrong key, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestVerifyEmptyModuleRejected(t *testing.T) {
	pub, priv := generateKeypair(t)
	sig := signModule(t, priv, "key-1", []byte{})

	err := signature.Verify(pub, []byte{}, sig)
	if err == nil {
		t.Fatal("expected error for empty module, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestVerifyMalformedSignatureSize(t *testing.T) {
	pub, _ := generateKeypair(t)
	module := []byte("hello wasm module bytes")

	sig := signature.Signature{
		KeyID: "key-1",
		Sig:   make([]byte, 32), // wrong size
	}

	err := signature.Verify(pub, module, sig)
	if err == nil {
		t.Fatal("expected error for malformed signature size, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}

	pub2, priv2, _ := ed25519.GenerateKey(rand.Reader)
	_ = priv2
	module2 := []byte("module bytes")
	for _, size := range []int{0, 63, 65, 128} {
		size := size
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			sig := signature.Signature{KeyID: "kA", Sig: make([]byte, size)}
			err := signature.Verify(pub2, module2, sig)
			if err == nil {
				t.Fatalf("Verify accepted signature of length %d", size)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestSignatureEnvelopeJSONRoundTrip(t *testing.T) {
	_, priv := generateKeypair(t)
	module := []byte("hello wasm module bytes")
	original := signModule(t, priv, "key-round-trip", module)

	data, err := json.Marshal(&original)
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}

	var decoded signature.Signature
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("UnmarshalJSON: %v", err)
	}

	if decoded.KeyID != original.KeyID {
		t.Errorf("KeyID mismatch: got %q, want %q", decoded.KeyID, original.KeyID)
	}
	if len(decoded.Sig) != len(original.Sig) {
		t.Fatalf("Sig length mismatch: got %d, want %d", len(decoded.Sig), len(original.Sig))
	}
	for i := range original.Sig {
		if decoded.Sig[i] != original.Sig[i] {
			t.Errorf("Sig byte %d mismatch", i)
			break
		}
	}
}

func TestSignatureEnvelopeBadBase64(t *testing.T) {
	raw := `{"key_id":"k1","signature_b64":"!!!not_valid_base64!!!"}`
	var sig signature.Signature
	err := json.Unmarshal([]byte(raw), &sig)
	if err == nil {
		t.Fatal("expected error for bad base64, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestSignatureEnvelopeMissingFields(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"missing key_id", `{"signature_b64":"AAAA"}`},
		{"missing signature_b64", `{"key_id":"k1"}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var sig signature.Signature
			err := json.Unmarshal([]byte(tc.raw), &sig)
			if err == nil {
				t.Fatalf("%s: expected error, got nil", tc.name)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.SIGNATURE_REJECTED {
				t.Fatalf("%s: expected SIGNATURE_REJECTED, got %v", tc.name, err)
			}
		})
	}
}
