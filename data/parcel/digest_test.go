package parcel

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func filterEq(field, value string) core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{core.NewStringFilterValue(value)},
	}}
}

func TestSealer_Digest_DiffersOnOperandAndIsNotBareSHA256(t *testing.T) {
	s := mustSealer(t, testKey())
	base := Parcel{V: Version, Tenant: "acme", Bearer: "agent-1", Hop: 0, Exp: time.Now().UTC().Add(time.Hour)}

	a := base
	a.Accesses = AccessSet{{Source: "crm", Table: "contacts", Filter: filterEq("ssn", "operand-A")}}
	b := base
	b.Accesses = AccessSet{{Source: "crm", Table: "contacts", Filter: filterEq("ssn", "operand-B")}}

	da, err := s.Digest(a)
	if err != nil {
		t.Fatalf("Digest(a): %v", err)
	}
	db, err := s.Digest(b)
	if err != nil {
		t.Fatalf("Digest(b): %v", err)
	}
	if da == db {
		t.Fatal("digests must differ when only the predicate operand differs")
	}

	canon, err := a.Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}
	bare := sha256.Sum256(canon)
	if da == hex.EncodeToString(bare[:]) {
		t.Fatal("Digest must not equal the bare sha256(canonical) — that is the oracle this method removes")
	}
}

func TestSealer_Digest_IsKeyedUnderTheDerivedKeyNotTheSealKey(t *testing.T) {
	key := testKey()
	p := Parcel{
		V: Version, Tenant: "acme", Bearer: "agent-1", Hop: 0,
		Exp:      time.Date(2026, 7, 30, 12, 0, 0, 0, time.UTC),
		Accesses: AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id"}, Limit: 10}},
	}
	canon, err := p.Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}

	derive := hmac.New(sha256.New, key)
	derive.Write([]byte("parcel-audit-digest"))
	mac := hmac.New(sha256.New, derive.Sum(nil))
	mac.Write(canon)
	want := hex.EncodeToString(mac.Sum(nil))

	got, err := mustSealer(t, key).Digest(p)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	if got != want {
		t.Fatalf("Digest is not HMAC(HMAC(sealKey,%q), canonical):\n got  %s\n want %s", "parcel-audit-digest", got, want)
	}

	raw := hmac.New(sha256.New, key)
	raw.Write(canon)
	if got == hex.EncodeToString(raw.Sum(nil)) {
		t.Fatal("Digest MACs under the raw sealing key — the derivation is gone")
	}
}

func TestSealer_Digest_Deterministic(t *testing.T) {
	s := mustSealer(t, testKey())
	p := Parcel{
		V: Version, Tenant: "acme", Bearer: "agent-1", Hop: 0,
		Exp:      time.Now().UTC().Add(time.Hour),
		Accesses: AccessSet{{Source: "crm", Table: "contacts"}},
	}
	d1, err := s.Digest(p)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	d2, err := s.Digest(p)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	if d1 != d2 {
		t.Fatalf("Digest must be deterministic over identical content: %q != %q", d1, d2)
	}
}

func TestSealer_Digest_DiffersByKey(t *testing.T) {
	p := Parcel{
		V: Version, Tenant: "acme", Bearer: "agent-1", Hop: 0,
		Exp:      time.Now().UTC().Add(time.Hour),
		Accesses: AccessSet{{Source: "crm", Table: "contacts"}},
	}
	k1 := testKey()
	k2 := append([]byte(nil), k1...)
	k2[0] ^= 0xFF

	d1, err := mustSealer(t, k1).Digest(p)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	d2, err := mustSealer(t, k2).Digest(p)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	if d1 == d2 {
		t.Fatal("digests must differ across different sealing keys")
	}
}

func TestSealer_AuthDigest_IgnoresTheHolderAndNothingElse(t *testing.T) {
	s := mustSealer(t, testKey())
	exp := time.Now().UTC().Add(time.Hour)
	base := Parcel{V: Version, Tenant: "acme", Bearer: "agent-1", Workflow: "swarm-A", Hop: 0, Exp: exp,
		Accesses: AccessSet{
			{Source: "crm", Table: "contacts", Filter: filterEq("ssn", "operand-A")},
			{Source: "hr", Table: "people"},
		},
		Links: []Link{{Name: "customer", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "crm_id"}}}

	want, err := s.AuthDigest(base)
	if err != nil {
		t.Fatalf("AuthDigest: %v", err)
	}

	for _, tc := range []struct {
		name  string
		apply func(*Parcel)
	}{
		{"handed off to another agent", func(p *Parcel) { p.Bearer = "agent-2" }},
		{"one hop further", func(p *Parcel) { p.Hop = 3 }},
		{"delegated with a redeemer", func(p *Parcel) { p.Redeemer = "agent-1" }},
		{"minted by another cohort", func(p *Parcel) { p.Workflow = "swarm-B" }},
	} {
		t.Run("same: "+tc.name, func(t *testing.T) {
			p := base
			tc.apply(&p)
			got, err := s.AuthDigest(p)
			if err != nil {
				t.Fatalf("AuthDigest: %v", err)
			}
			if got != want {
				t.Fatalf("%s changed the authorization identity: the ceiling would count it twice", tc.name)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		apply func(*Parcel)
	}{
		{"another tenant", func(p *Parcel) { p.Tenant = "globex" }},
		{"another table", func(p *Parcel) {
			p.Accesses = AccessSet{{Source: "crm", Table: "deals"}, {Source: "hr", Table: "people"}}
		}},
		{"another predicate operand", func(p *Parcel) {
			p.Accesses = AccessSet{
				{Source: "crm", Table: "contacts", Filter: filterEq("ssn", "operand-B")},
				{Source: "hr", Table: "people"},
			}
		}},
		{"another link", func(p *Parcel) {
			p.Links = []Link{{Name: "other", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "x"}}
		}},
		{"re-issued with a fresh expiry", func(p *Parcel) { p.Exp = exp.Add(time.Second) }},
	} {
		t.Run("differs: "+tc.name, func(t *testing.T) {
			p := base
			tc.apply(&p)
			got, err := s.AuthDigest(p)
			if err != nil {
				t.Fatalf("AuthDigest: %v", err)
			}
			if got == want {
				t.Fatalf("%s left the authorization identity unchanged", tc.name)
			}
		})
	}

	d, err := s.Digest(base)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	if d == want {
		t.Fatal("AuthDigest must not equal Digest: they answer different questions and are keyed apart")
	}
	canon, err := base.authorizationCanonical()
	if err != nil {
		t.Fatalf("authorizationCanonical: %v", err)
	}
	bare := sha256.Sum256(canon)
	if want == hex.EncodeToString(bare[:]) {
		t.Fatal("AuthDigest must not equal a bare sha256 — the preimage carries predicate operands in plaintext")
	}
}
