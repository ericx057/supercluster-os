package result

import (
	"bytes"
	"strings"
	"testing"
)

func key(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

func TestConfiguredKeyring_SameKeysSameHash(t *testing.T) {
	a, err := NewConfiguredKeyring("acme", [][]byte{key(1)}, nil)
	if err != nil {
		t.Fatalf("NewConfiguredKeyring: %v", err)
	}
	b, err := NewConfiguredKeyring("acme", [][]byte{key(1)}, nil)
	if err != nil {
		t.Fatalf("NewConfiguredKeyring: %v", err)
	}
	ha, err := a.Hash("acme", []byte("alice@example.com"))
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	hb, err := b.Hash("acme", []byte("alice@example.com"))
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	if ha != hb {
		t.Fatalf("two replicas produced different hashes for one value:\n%s\n%s", ha, hb)
	}
}

func TestUnseededKeyring_HasNoKeyAtAll(t *testing.T) {
	k := NewMemoryKeyring(nil)
	if _, err := k.Hash("acme", []byte("x")); err == nil {
		t.Fatal("an unseeded keyring must refuse rather than invent a key")
	} else if !strings.Contains(err.Error(), "redaction_key_missing") {
		t.Fatalf("err = %v, want redaction_key_missing", err)
	}
}

func TestConfiguredKeyring_LastKeyIsCurrentAndPriorVersionsSurvive(t *testing.T) {
	k, err := NewConfiguredKeyring("acme", [][]byte{key(1), key(2), key(3)}, nil)
	if err != nil {
		t.Fatalf("NewConfiguredKeyring: %v", err)
	}
	v, err := k.CurrentVersion("acme")
	if err != nil {
		t.Fatalf("CurrentVersion: %v", err)
	}
	if v != 3 {
		t.Fatalf("current version = %d, want 3 (oldest-first ordering)", v)
	}

	current, _ := k.Hash("acme", []byte("v"))
	atThree, _ := k.HashAt("acme", 3, []byte("v"))
	if current != atThree {
		t.Fatal("Hash must agree with HashAt(current)")
	}
	for version := 1; version <= 3; version++ {
		if _, err := k.HashAt("acme", version, []byte("v")); err != nil {
			t.Fatalf("HashAt(%d): %v — a rotation orphaned earlier hashes", version, err)
		}
	}
	one, _ := k.HashAt("acme", 1, []byte("v"))
	if one == atThree {
		t.Fatal("version 1 and 3 hash identically; the keys were not seeded independently")
	}
}

func TestConfiguredKeyring_RefusesAShortKey(t *testing.T) {
	if _, err := NewConfiguredKeyring("acme", [][]byte{bytes.Repeat([]byte{1}, 16)}, nil); err == nil {
		t.Fatal("a 16-byte HMAC key must be refused")
	}
}

func TestConfiguredKeyring_RequiresATenantAndAKey(t *testing.T) {
	if _, err := NewConfiguredKeyring("", [][]byte{key(1)}, nil); err == nil {
		t.Fatal("a keyring seeded for no tenant hashes nothing")
	}
	if _, err := NewConfiguredKeyring("acme", nil, nil); err == nil {
		t.Fatal("a keyring seeded with no keys is the unseeded one wearing a safe name")
	}
}

func TestConfiguredKeyring_TenantsDoNotShareHashes(t *testing.T) {
	a, _ := NewConfiguredKeyring("acme", [][]byte{key(1)}, nil)
	b, _ := NewConfiguredKeyring("globex", [][]byte{key(1)}, nil)
	ha, _ := a.Hash("acme", []byte("alice@example.com"))
	hb, _ := b.Hash("globex", []byte("alice@example.com"))
	if ha == hb {
		t.Fatal("two tenants holding the same key produced the same hash")
	}
}

func TestConfiguredKeyring_SeedingReportsTheRealVersionSequence(t *testing.T) {
	var events []RotationEvent
	if _, err := NewConfiguredKeyring("acme", [][]byte{key(1), key(2)},
		func(e RotationEvent) { events = append(events, e) }); err != nil {
		t.Fatalf("NewConfiguredKeyring: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("rotation events = %d, want one per seeded key", len(events))
	}
	if events[0].NewVersion != 1 || events[1].NewVersion != 2 {
		t.Fatalf("seeded versions are not 1..n: %+v", events)
	}
}
