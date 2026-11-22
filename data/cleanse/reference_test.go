package cleanse

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestReferenceRegistryBuiltins(t *testing.T) {
	r := NewReferenceRegistry()
	if !r.Has("iso_3166_alpha2") || !r.Has("iso_4217") || !r.Has("iso_639_1") {
		t.Fatal("built-in sets must be present")
	}
	canon, ok, err := r.Resolve("iso_3166_alpha2", "United States")
	if err != nil || !ok || canon != "US" {
		t.Errorf("resolve US = %q/%v/%v", canon, ok, err)
	}
	if c, ok, _ := r.Resolve("iso_4217", "  euro "); !ok || c != "EUR" {
		t.Errorf("resolve EUR = %q/%v", c, ok)
	}
	if _, ok, err := r.Resolve("iso_3166_alpha2", "Atlantis"); ok || err != nil {
		t.Errorf("unknown value = %v/%v, want false/nil", ok, err)
	}
	_, _, err = r.Resolve("nope", "x")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("unknown set: want CLEANSE_RULE_INVALID, got %v", err)
	}
}

func TestReferenceRegistryRegister(t *testing.T) {
	r := NewReferenceRegistry()
	r.Register("dept", map[string]string{"ENG": "Engineering", "eng.": "Engineering"})
	if c, ok, _ := r.Resolve("dept", "eng."); !ok || c != "Engineering" {
		t.Errorf("custom set resolve = %q/%v", c, ok)
	}
}

func TestReferenceRegistryCaseInsensitiveRoundTrip(t *testing.T) {
	r := NewReferenceRegistry()
	r.Register("dept", map[string]string{"ENG": "Engineering"})
	canon, ok, err := r.Resolve("dept", "eng")
	if err != nil || !ok || canon != "Engineering" {
		t.Errorf("case-insensitive round-trip: got %q/%v/%v, want Engineering/true/nil", canon, ok, err)
	}
}
