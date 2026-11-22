package cleanse

import "testing"

func TestCompileApplyRow(t *testing.T) {
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "people"},
		Rules: []Rule{
			{ID: "1", Column: "name", Type: RuleTypeNormalize, Ops: []string{"trim", "lowercase"}},
			{ID: "2", Column: "ssn", Type: RuleTypeValidateQuarantine, Params: map[string]string{"matches": `^\d{3}-\d{2}-\d{4}$`}},
		},
	}
	cr, err := Compile(rs, NewReferenceRegistry())
	if err != nil {
		t.Fatal(err)
	}
	in := Row{"name": "  ALICE ", "ssn": "not-an-ssn"}
	got := cr.ApplyRow(in)
	if len(got) != 2 {
		t.Fatalf("want 2 cell results, got %d", len(got))
	}
	if got[0].Column != "name" || got[0].Out != "alice" || got[0].Act != ActionChanged {
		t.Errorf("name cell wrong: %+v", got[0])
	}
	if got[1].Column != "ssn" || got[1].Act != ActionQuarantine {
		t.Errorf("ssn cell wrong: %+v", got[1])
	}
	if in["name"] != "  ALICE " {
		t.Errorf("ApplyRow mutated input row: %q", in["name"])
	}
}

func TestCompileApplyRowChainsSameColumn(t *testing.T) {
	rs := Ruleset{
		Name: "r", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{
			{ID: "1", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}},
			{ID: "2", Column: "c", Type: RuleTypeNormalize, Ops: []string{"uppercase"}},
		},
	}
	cr, err := Compile(rs, NewReferenceRegistry())
	if err != nil {
		t.Fatal(err)
	}
	got := cr.ApplyRow(Row{"c": "  abc "})
	if len(got) != 2 {
		t.Fatalf("want 2 cell results, got %d", len(got))
	}
	if got[0].Out != "abc" {
		t.Errorf("rule 1 out: want %q got %q", "abc", got[0].Out)
	}
	if got[1].Out != "ABC" {
		t.Errorf("rule 2 out: want %q got %q", "ABC", got[1].Out)
	}
}

func TestCompileInvalidRulePropagates(t *testing.T) {
	rs := Ruleset{
		Name: "r", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "1", Column: "c", Type: RuleTypeNormalize}},
	}
	if _, err := Compile(rs, NewReferenceRegistry()); err == nil {
		t.Fatal("want CLEANSE_RULE_INVALID, got nil")
	}
}
