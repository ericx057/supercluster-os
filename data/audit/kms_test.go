package audit

import (
	"bytes"
	"context"
	"testing"
)

func TestRotatedKeyring_DecryptsEventsFromEveryPriorMasterKey(t *testing.T) {
	ctx := context.Background()
	old := bytes.Repeat([]byte{1}, 32)
	keys := map[string][]byte{"old": old, "new": bytes.Repeat([]byte{2}, 32)}
	first, err := NewStaticMasterKeyring("old", keys, "old")
	if err != nil {
		t.Fatal(err)
	}
	rotated, err := NewStaticMasterKeyring("new", keys, "old")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewCipherEncryptor(rotated)
	if err != nil {
		t.Fatal(err)
	}
	for _, master := range []MasterKey{NewStaticMasterKey(old), first, rotated} {
		writer, err := NewCipherEncryptor(master)
		if err != nil {
			t.Fatal(err)
		}
		ct, wrapped, err := writer.EncryptEvent(ctx, "tenant", []byte("event"))
		if err != nil {
			t.Fatal(err)
		}
		if pt, err := reader.DecryptEvent(ctx, "tenant", ct, wrapped); err != nil || string(pt) != "event" {
			t.Fatal("historical event lost", err)
		}
		if pt, err := reader.DecryptEvent(ctx, "other", ct, wrapped); err == nil || pt != nil {
			t.Fatal("tenant isolation lost")
		}
		wrapped[len(wrapped)-1] ^= 1
		if pt, err := reader.DecryptEvent(ctx, "tenant", ct, wrapped); err == nil || pt != nil {
			t.Fatal("tampered wrap accepted")
		}
	}
}

func TestMasterKeyringUnwrapsEveryConfiguredLegacyKey(t *testing.T) {
	dek := bytes.Repeat([]byte{9}, 32)
	keys := map[string][]byte{
		"data-gateway":    bytes.Repeat([]byte{1}, 32),
		"effects-gateway": bytes.Repeat([]byte{2}, 32),
		"cleanworker":     bytes.Repeat([]byte{3}, 32),
		"current":         bytes.Repeat([]byte{4}, 32),
	}
	ring, err := NewStaticMasterKeyring("current", keys, "data-gateway")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"data-gateway", "effects-gateway", "cleanworker"} {
		wrapped, err := NewStaticMasterKey(keys[id]).Wrap(dek)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ring.Unwrap(wrapped)
		if err != nil || !bytes.Equal(got, dek) {
			t.Fatalf("legacy key %q: got %x, err %v", id, got, err)
		}
	}
}

func TestMasterKeyring_UnwrapsLegacyAndPreviouslyWrappedDEKs(t *testing.T) {
	old := bytes.Repeat([]byte{1}, 32)
	current := bytes.Repeat([]byte{2}, 32)
	dek := bytes.Repeat([]byte{3}, 32)
	gcm, err := newAESGCM(old)
	if err != nil {
		t.Fatal(err)
	}
	nonce := []byte("SCMK12345678")
	legacy := gcm.Seal(bytes.Clone(nonce), nonce, dek, nil)
	first, err := NewStaticMasterKeyring("old", map[string][]byte{"old": old}, "old")
	if err != nil {
		t.Fatal(err)
	}
	previous, err := first.Wrap(dek)
	if err != nil {
		t.Fatal(err)
	}
	ring, err := NewStaticMasterKeyring("new", map[string][]byte{"old": old, "new": current, "dup": current}, "old")
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := ring.Wrap(dek)
	if err != nil {
		t.Fatal(err)
	}
	if string(wrapped[:4]) != "SCMK" || wrapped[4] != 1 || string(wrapped[6:9]) != "new" {
		t.Fatal("missing active header")
	}
	for _, b := range [][]byte{legacy, previous, wrapped} {
		pt, err := ring.Unwrap(b)
		if err != nil || !bytes.Equal(pt, dek) {
			t.Fatal("historical unwrap failed", err)
		}
	}
	for i := range wrapped {
		bad := bytes.Clone(wrapped)
		bad[i] ^= 1
		if pt, err := ring.Unwrap(bad); err == nil || pt != nil {
			t.Fatal("accepted tampering")
		}
		if pt, err := ring.Unwrap(wrapped[:i]); err == nil || pt != nil {
			t.Fatal("accepted truncation")
		}
	}
	bad := bytes.Clone(wrapped)
	copy(bad[6:9], "dup")
	if pt, err := ring.Unwrap(bad); err == nil || pt != nil {
		t.Fatal("unauthenticated key ID")
	}
	missing, err := NewStaticMasterKeyring("new", map[string][]byte{"new": current}, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{legacy, previous} {
		if pt, err := missing.Unwrap(b); err == nil || pt != nil {
			t.Fatal("accepted missing key")
		}
	}
	current[0] ^= 1
	if pt, err := ring.Unwrap(wrapped); err != nil || !bytes.Equal(pt, dek) {
		t.Fatal("key not copied")
	}
	for _, keys := range []map[string][]byte{nil, {"new": old, "": old}, {"new": old, "bad": []byte("short")}} {
		if _, err := NewStaticMasterKeyring("new", keys, ""); err == nil {
			t.Fatal("accepted invalid keyring")
		}
	}
	if _, err := NewStaticMasterKeyring("new", map[string][]byte{"new": old}, "missing"); err == nil {
		t.Fatal("accepted absent legacy key")
	}
}

func deterministicMEK() MasterKey {
	b := make([]byte, 32)
	for i := range b {
		b[i] = 0xAB
	}
	return NewStaticMasterKey(b)
}

func TestEncryptor_RoundTrip(t *testing.T) {
	t.Parallel()
	enc, err := newCipherEncryptor(deterministicMEK())
	if err != nil {
		t.Fatalf("newCipherEncryptor: %v", err)
	}
	plaintext := []byte(`{"event_id":"01H","tenant":"tenant-a"}`)
	ct, wrapped, err := enc.EncryptEvent(context.Background(), "tenant-a", plaintext)
	if err != nil {
		t.Fatalf("EncryptEvent: %v", err)
	}
	if len(ct) == 0 || len(wrapped) == 0 {
		t.Fatal("encryptor returned empty ciphertext or wrapped DEK")
	}
	out, err := enc.DecryptEvent(context.Background(), "tenant-a", ct, wrapped)
	if err != nil {
		t.Fatalf("DecryptEvent: %v", err)
	}
	if !bytes.Equal(plaintext, out) {
		t.Fatalf("round-trip mismatch: got %q want %q", out, plaintext)
	}
}

func TestEncryptor_TenantIsolation(t *testing.T) {
	t.Parallel()
	enc, err := newCipherEncryptor(deterministicMEK())
	if err != nil {
		t.Fatalf("newCipherEncryptor: %v", err)
	}
	plaintext := []byte("secret-data")
	ct, wrappedA, err := enc.EncryptEvent(context.Background(), "tenant-a", plaintext)
	if err != nil {
		t.Fatalf("EncryptEvent: %v", err)
	}
	if _, _, err := enc.EncryptEvent(context.Background(), "tenant-b", []byte("warmup")); err != nil {
		t.Fatalf("EncryptEvent B: %v", err)
	}
	if _, err := enc.DecryptEvent(context.Background(), "tenant-b", ct, wrappedA); err == nil {
		t.Fatal("expected decryption failure under tenant-b for tenant-a ciphertext, got nil")
	}
}

func TestEncryptor_CiphertextNotPlaintext(t *testing.T) {
	t.Parallel()
	enc, err := newCipherEncryptor(deterministicMEK())
	if err != nil {
		t.Fatalf("newCipherEncryptor: %v", err)
	}
	plaintext := []byte("the-quick-brown-fox-canary-marker")
	ct, _, err := enc.EncryptEvent(context.Background(), "tenant-a", plaintext)
	if err != nil {
		t.Fatalf("EncryptEvent: %v", err)
	}
	if bytes.Contains(ct, plaintext) {
		t.Fatal("ciphertext contains plaintext bytes verbatim")
	}
}

func TestEncryptor_DEKCachedPerTenant(t *testing.T) {
	t.Parallel()
	enc, err := newCipherEncryptor(deterministicMEK())
	if err != nil {
		t.Fatalf("newCipherEncryptor: %v", err)
	}
	_, w1, err := enc.EncryptEvent(context.Background(), "tenant-a", []byte("a"))
	if err != nil {
		t.Fatalf("EncryptEvent #1: %v", err)
	}
	_, w2, err := enc.EncryptEvent(context.Background(), "tenant-a", []byte("b"))
	if err != nil {
		t.Fatalf("EncryptEvent #2: %v", err)
	}
	if !bytes.Equal(w1, w2) {
		t.Fatalf("DEK not cached: wrappedDEK differs across calls\n#1=%x\n#2=%x", w1, w2)
	}
}
