package lineage

import "testing"

func TestResultIDFromDigest_IsDeterministic(t *testing.T) {
	const d = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	a, err := ResultIDFromDigest(d)
	if err != nil {
		t.Fatalf("ResultIDFromDigest: %v", err)
	}
	b, err := ResultIDFromDigest(d)
	if err != nil {
		t.Fatalf("ResultIDFromDigest: %v", err)
	}
	if a != b {
		t.Fatalf("same digest must yield the same id: %q vs %q", a, b)
	}
}

func TestResultIDFromDigest_DistinctDigestsDistinctIDs(t *testing.T) {
	a, err := ResultIDFromDigest("digest-one")
	if err != nil {
		t.Fatal(err)
	}
	b, err := ResultIDFromDigest("digest-two")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatalf("distinct digests must not collide, both = %q", a)
	}
}

func TestResultIDFromDigest_IsACanonicalV4(t *testing.T) {
	id, err := ResultIDFromDigest("some-keyed-digest")
	if err != nil {
		t.Fatalf("ResultIDFromDigest: %v", err)
	}
	if _, err := ParseResultID(string(id)); err != nil {
		t.Fatalf("derived id %q must parse as a canonical v4: %v", id, err)
	}
}

func TestResultIDFromDigest_EmptyRefuses(t *testing.T) {
	for _, in := range []string{"", "   ", "\t"} {
		if _, err := ResultIDFromDigest(in); err == nil {
			t.Fatalf("an empty digest (%q) must refuse", in)
		}
	}
}

func TestResultIDFromDigest_DoesNotEmbedTheDigest(t *testing.T) {
	const d = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	id, err := ResultIDFromDigest(d)
	if err != nil {
		t.Fatalf("ResultIDFromDigest: %v", err)
	}
	bare := ""
	for _, r := range string(id) {
		if r != '-' {
			bare += string(r)
		}
	}
	if len(bare) < 8 {
		t.Fatalf("unexpected id shape %q", id)
	}
	if bare[:8] == d[:8] {
		t.Fatalf("the id must not carry the digest's leading bytes: id=%q digest=%q", id, d)
	}
}
