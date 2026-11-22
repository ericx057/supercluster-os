package signature_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func genKey(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("genKey: %v", err)
	}
	return pub, priv
}

func makeSignedEnv(t *testing.T, priv ed25519.PrivateKey, keyID signature.KeyID, module []byte) signature.Signature {
	t.Helper()
	raw := ed25519.Sign(priv, module)
	var arr [signature.SignatureSize]byte
	copy(arr[:], raw)
	return signature.Signature{KeyID: keyID, Sig: arr[:]}
}

func TestKeyRingEmptyRejects(t *testing.T) {
	ring := signature.NewKeyRing()
	_, priv := genKey(t)
	module := []byte("module data")
	sig := makeSignedEnv(t, priv, "orphan", module)

	err := ring.Verify(module, sig)
	if err == nil {
		t.Fatal("expected error from empty ring, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestKeyRingAddVerify(t *testing.T) {
	ring := signature.NewKeyRing()
	pub, priv := genKey(t)
	if err := ring.Add("k1", pub); err != nil {
		t.Fatalf("Add: %v", err)
	}

	module := []byte("adapter binary data")
	sig := makeSignedEnv(t, priv, "k1", module)

	if err := ring.Verify(module, sig); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestKeyRingRotation(t *testing.T) {
	ring := signature.NewKeyRing()
	pubA, privA := genKey(t)
	pubB, privB := genKey(t)

	if err := ring.Add("key-a", pubA); err != nil {
		t.Fatalf("Add key-a: %v", err)
	}

	module := []byte("module v1")
	sigA := makeSignedEnv(t, privA, "key-a", module)

	if err := ring.Verify(module, sigA); err != nil {
		t.Fatalf("before rotation: %v", err)
	}

	if err := ring.Add("key-b", pubB); err != nil {
		t.Fatalf("Add key-b: %v", err)
	}

	sigB := makeSignedEnv(t, privB, "key-b", module)

	if err := ring.Verify(module, sigA); err != nil {
		t.Fatalf("after adding B, A-signed: %v", err)
	}
	if err := ring.Verify(module, sigB); err != nil {
		t.Fatalf("after adding B, B-signed: %v", err)
	}

	if err := ring.Remove("key-a"); err != nil {
		t.Fatalf("Remove key-a: %v", err)
	}

	err := ring.Verify(module, sigA)
	if err == nil {
		t.Fatal("expected rejection after removing key-a, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED after rotation, got %v", err)
	}

	if err := ring.Verify(module, sigB); err != nil {
		t.Fatalf("after rotation, B-signed still should verify: %v", err)
	}
}

func TestKeyRingRevocation(t *testing.T) {
	ring := signature.NewKeyRing()
	pub, priv := genKey(t)
	if err := ring.Add("revoke-me", pub); err != nil {
		t.Fatalf("Add: %v", err)
	}

	module := []byte("module data")
	sig := makeSignedEnv(t, priv, "revoke-me", module)

	if err := ring.Verify(module, sig); err != nil {
		t.Fatalf("before revocation: %v", err)
	}

	if err := ring.Remove("revoke-me"); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	err := ring.Verify(module, sig)
	if err == nil {
		t.Fatal("expected rejection after revocation, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("expected SIGNATURE_REJECTED, got %v", err)
	}
}

func TestKeyRingMultipleKeysVerify(t *testing.T) {
	ring := signature.NewKeyRing()

	pub1, _ := genKey(t)
	pub2, priv2 := genKey(t)
	pub3, _ := genKey(t)

	if err := ring.Add("k1", pub1); err != nil {
		t.Fatalf("Add k1: %v", err)
	}
	if err := ring.Add("k2", pub2); err != nil {
		t.Fatalf("Add k2: %v", err)
	}
	if err := ring.Add("k3", pub3); err != nil {
		t.Fatalf("Add k3: %v", err)
	}

	module := []byte("some wasm bytes")
	sig := makeSignedEnv(t, priv2, "k2", module)

	if err := ring.Verify(module, sig); err != nil {
		t.Fatalf("any-of-N verify: %v", err)
	}
}

func TestKeyRingList(t *testing.T) {
	ring := signature.NewKeyRing()

	pub1, _ := genKey(t)
	pub2, _ := genKey(t)
	pub3, _ := genKey(t)

	if err := ring.Add("charlie", pub3); err != nil {
		t.Fatalf("Add charlie: %v", err)
	}
	if err := ring.Add("alice", pub1); err != nil {
		t.Fatalf("Add alice: %v", err)
	}
	if err := ring.Add("bob", pub2); err != nil {
		t.Fatalf("Add bob: %v", err)
	}

	ids := ring.List()
	if len(ids) != 3 {
		t.Fatalf("expected 3 keys, got %d", len(ids))
	}
	want := []signature.KeyID{"alice", "bob", "charlie"}
	for i, id := range ids {
		if id != want[i] {
			t.Errorf("index %d: got %q, want %q", i, id, want[i])
		}
	}
}

func TestKeyRingAddDuplicate(t *testing.T) {
	ring := signature.NewKeyRing()
	pub, _ := genKey(t)

	if err := ring.Add("dup", pub); err != nil {
		t.Fatalf("first Add: %v", err)
	}

	pub2, _ := genKey(t)
	err := ring.Add("dup", pub2)
	if err == nil {
		t.Fatal("expected error for duplicate key, got nil")
	}
	if err != signature.ErrKeyExists {
		t.Fatalf("expected ErrKeyExists, got %v", err)
	}
}

func TestKeyRingAddMalformedKeyRejected(t *testing.T) {
	ring := signature.NewKeyRing()
	cases := []struct {
		name string
		key  ed25519.PublicKey
	}{
		{"empty", ed25519.PublicKey{}},
		{"short", make(ed25519.PublicKey, 16)},
		{"long", make(ed25519.PublicKey, 64)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ring.Add("test", tc.key)
			if err != signature.ErrBadPublicKey {
				t.Fatalf("len=%d: expected ErrBadPublicKey, got %v", len(tc.key), err)
			}
		})
	}
}

func TestKeyRingRemoveMissing(t *testing.T) {
	ring := signature.NewKeyRing()

	err := ring.Remove("no-such-key")
	if err == nil {
		t.Fatal("expected error for missing key, got nil")
	}
	if err != signature.ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestKeyRingConcurrentSafe(t *testing.T) {
	ring := signature.NewKeyRing()

	pub0, priv0 := genKey(t)
	if err := ring.Add("stable", pub0); err != nil {
		t.Fatalf("pre-register stable key: %v", err)
	}
	module := []byte("concurrent module")
	sig0 := makeSignedEnv(t, priv0, "stable", module)

	var wg sync.WaitGroup
	const goroutines = 64

	for i := 0; i < goroutines/2; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			pub, _ := genKey(t)
			id := signature.KeyID(fmt.Sprintf("tmp-%d", n))
			if err := ring.Add(id, pub); err != nil {
				t.Errorf("Add(%s) failed: %v", id, err)
				return
			}
			if err := ring.Remove(id); err != nil {
				t.Errorf("Remove(%s) failed: %v", id, err)
			}
		}(i)
	}

	for i := 0; i < goroutines/2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = ring.Verify(module, sig0)
		}()
	}

	wg.Wait()
}

func TestKeyRingKeyIDExpectedFormat(t *testing.T) {
	pub, _ := genKey(t)

	cases := []struct {
		name  string
		keyID signature.KeyID
		valid bool
	}{
		{"empty", "", false},
		{"valid alphanumeric", "key123", true},
		{"valid with dots", "my.key.id", true},
		{"valid with dashes", "key-v2", true},
		{"valid with underscores", "key_v2", true},
		{"invalid space", "key id", false},
		{"invalid slash", "key/id", false},
		{"invalid at", "key@id", false},
		{"too long 129 chars", signature.KeyID(make129Chars()), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			freshRing := signature.NewKeyRing()
			err := freshRing.Add(tc.keyID, pub)
			if tc.valid && err != nil {
				t.Errorf("expected Add to succeed for %q, got %v", tc.keyID, err)
			}
			if !tc.valid && err == nil {
				t.Errorf("expected Add to fail for %q, got nil", tc.keyID)
			}
			if !tc.valid && err != nil && err != signature.ErrBadKeyID {
				t.Errorf("expected ErrBadKeyID for %q, got %v", tc.keyID, err)
			}
		})
	}
}

func make129Chars() string {
	b := make([]byte, 129)
	for i := range b {
		b[i] = 'a'
	}
	return string(b)
}
