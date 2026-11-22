package oauthbroker

import (
	"bytes"
	"testing"
)

func TestTokenKeyringOpensOldCiphertextAndSealsWithCurrentKey(t *testing.T) {
	old := bytes.Repeat([]byte{1}, 32)
	current := bytes.Repeat([]byte{2}, 32)
	first, err := newTokenKeyring("old", map[string][]byte{"old": old}, "old")
	if err != nil {
		t.Fatal(err)
	}
	previous, err := first.seal([]byte("refresh-token"))
	if err != nil {
		t.Fatal(err)
	}
	ring, err := newTokenKeyring("new", map[string][]byte{"old": old, "new": current, "dup": current}, "old")
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := newGCM(old)
	if err != nil {
		t.Fatal(err)
	}
	nonce := []byte("SCOA12345678")
	legacy := gcm.Seal(bytes.Clone(nonce), nonce, []byte("refresh-token"), nil)
	ct, err := ring.seal([]byte("refresh-token"))
	if err != nil {
		t.Fatal(err)
	}
	if string(ct[:4]) != "SCOA" || ct[4] != 1 || string(ct[6:9]) != "new" {
		t.Fatal("missing active header")
	}
	for _, b := range [][]byte{legacy, previous, ct} {
		pt, err := ring.open(b)
		if err != nil || string(pt) != "refresh-token" {
			t.Fatal("historical read failed", err)
		}
	}
	for i := range ct {
		bad := bytes.Clone(ct)
		bad[i] ^= 1
		if pt, err := ring.open(bad); err == nil || pt != nil {
			t.Fatal("accepted tampering")
		}
	}
	for i := range ct {
		if pt, err := ring.open(ct[:i]); err == nil || pt != nil {
			t.Fatal("accepted truncation")
		}
	}
	bad := bytes.Clone(ct)
	copy(bad[6:9], "dup")
	if pt, err := ring.open(bad); err == nil || pt != nil {
		t.Fatal("unauthenticated key ID")
	}
	missing, err := newTokenKeyring("new", map[string][]byte{"new": current}, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{legacy, previous} {
		if pt, err := missing.open(b); err == nil || pt != nil {
			t.Fatal("accepted missing key")
		}
	}
	current[0] ^= 1
	if pt, err := ring.open(ct); err != nil || string(pt) != "refresh-token" {
		t.Fatal("key not copied")
	}
	for _, keys := range []map[string][]byte{nil, {"new": old, "": old}, {"new": old, "bad": []byte("short")}} {
		if _, err := newTokenKeyring("new", keys, ""); err == nil {
			t.Fatal("accepted invalid keyring")
		}
	}
	if _, err := newTokenKeyring("new", map[string][]byte{"new": old}, "missing"); err == nil {
		t.Fatal("accepted absent legacy key")
	}
}

func TestSealOpen_RoundTripAndTamper(t *testing.T) {
	key := bytes.Repeat([]byte{0x2a}, 32)
	ct, err := seal(key, []byte("refresh-token"))
	if err != nil {
		t.Fatal(err)
	}
	pt, err := open(key, ct)
	if err != nil || string(pt) != "refresh-token" {
		t.Fatalf("open=%q err=%v", pt, err)
	}
	ct[len(ct)-1] ^= 0xff
	if _, err := open(key, ct); err == nil {
		t.Fatal("want auth failure on tamper")
	}
	if _, err := open(bytes.Repeat([]byte{0x01}, 32), ct); err == nil {
		t.Fatal("want failure on wrong key")
	}
}

func TestSeal_RejectsNon256BitKey(t *testing.T) {
	if _, err := seal(bytes.Repeat([]byte{0x2a}, 16), []byte("x")); err == nil {
		t.Fatal("want error for 16-byte key (must enforce AES-256)")
	}
	if _, err := open(bytes.Repeat([]byte{0x2a}, 16), []byte("xxxxxxxxxxxxxxxxxxxx")); err == nil {
		t.Fatal("want error opening with 16-byte key")
	}
}

func TestOpen_RejectsShortCiphertext(t *testing.T) {
	key := bytes.Repeat([]byte{0x2a}, 32)
	if _, err := open(key, []byte("short")); err == nil {
		t.Fatal("want error for ciphertext shorter than nonce")
	}
}

func TestSeal_NonceIsRandom(t *testing.T) {
	key := bytes.Repeat([]byte{0x2a}, 32)
	a, _ := seal(key, []byte("same"))
	b, _ := seal(key, []byte("same"))
	if bytes.Equal(a, b) {
		t.Fatal("two seals identical: nonce not random")
	}
}
