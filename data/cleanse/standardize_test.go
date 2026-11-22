package cleanse

import "testing"

func TestStandardize(t *testing.T) {
	s := standardizeTransform{setID: "iso_3166_alpha2", refs: NewReferenceRegistry()}
	out, act, err := s.Apply(Row{"country": "United States"}, "country")
	if err != nil {
		t.Fatal(err)
	}
	if out != "US" || act != ActionChanged {
		t.Errorf("standardize = %q/%v, want US/changed", out, act)
	}
	if _, act, _ := s.Apply(Row{"country": "US"}, "country"); act != ActionUnchanged {
		t.Error("canonical value must be unchanged")
	}
	if out, act, _ := s.Apply(Row{"country": "Atlantis"}, "country"); out != "Atlantis" || act != ActionUnchanged {
		t.Errorf("unmappable = %q/%v, want preserved/unchanged", out, act)
	}
}

func TestStandardizeErrorPath(t *testing.T) {
	s := standardizeTransform{setID: "nonexistent_set", refs: NewReferenceRegistry()}
	out, act, err := s.Apply(Row{"country": "US"}, "country")
	if err == nil {
		t.Error("unknown set must return an error")
	}
	if out != "US" || act != ActionUnchanged {
		t.Errorf("error path: want US/unchanged, got %q/%v", out, act)
	}
}

func TestStandardizeEmptyInput(t *testing.T) {
	s := standardizeTransform{setID: "iso_3166_alpha2", refs: NewReferenceRegistry()}
	out, act, err := s.Apply(Row{"country": ""}, "country")
	if err != nil || act != ActionUnchanged || out != "" {
		t.Errorf("empty input: want ''/unchanged/nil, got %q/%v/%v", out, act, err)
	}
}
