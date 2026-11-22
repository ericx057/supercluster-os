package cleanse

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestRuleTypeString(t *testing.T) {
	cases := map[RuleType]string{
		RuleTypeUnspecified:        "unspecified",
		RuleTypeNormalize:          "normalize",
		RuleTypeCoerce:             "coerce",
		RuleTypeStandardize:        "standardize",
		RuleTypeImpute:             "impute",
		RuleTypeValidateQuarantine: "validate_or_quarantine",
		RuleType(99):               "unspecified",
	}
	for rt, want := range cases {
		if got := rt.String(); got != want {
			t.Errorf("RuleType(%d).String() = %q, want %q", int(rt), got, want)
		}
	}
}

func TestRulesetValidate(t *testing.T) {
	good := Ruleset{
		Name:   "norm_contacts",
		Target: Target{Source: "crm_pg", Object: "contacts"},
		Rules: []Rule{
			{ID: "trim_email", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}},
		},
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("good.Validate() = %v, want nil", err)
	}

	var ce *core.Error
	noTarget := Ruleset{Name: "x", Rules: good.Rules}
	if err := noTarget.Validate(); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("missing target: want CLEANSE_RULE_INVALID, got %v", err)
	}
	dup := Ruleset{
		Name: "x", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{
			{ID: "a", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}},
			{ID: "a", Column: "d", Type: RuleTypeNormalize, Ops: []string{"trim"}},
		},
	}
	if err := dup.Validate(); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("duplicate rule id: want CLEANSE_RULE_INVALID, got %v", err)
	}
	noRules := Ruleset{Name: "x", Target: Target{Source: "s", Object: "o"}}
	if err := noRules.Validate(); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("no rules: want CLEANSE_RULE_INVALID, got %v", err)
	}

	unspecifiedType := Ruleset{
		Name: "x", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{
			{ID: "a", Column: "c", Type: RuleTypeUnspecified},
		},
	}
	if err := unspecifiedType.Validate(); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("unspecified rule type: want CLEANSE_RULE_INVALID, got %v", err)
	}
}

func TestRuleValidate(t *testing.T) {
	var ce *core.Error

	good := Rule{ID: "a", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}}
	if err := good.Validate(); err != nil {
		t.Fatalf("good.Validate() = %v, want nil", err)
	}

	noID := Rule{Column: "c", Type: RuleTypeNormalize}
	if err := noID.Validate(); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("missing id: want CLEANSE_RULE_INVALID, got %v", err)
	}

	noColumn := Rule{ID: "a", Type: RuleTypeNormalize}
	if err := noColumn.Validate(); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("missing column: want CLEANSE_RULE_INVALID, got %v", err)
	}
}

func TestRulesetColumns(t *testing.T) {
	rs := Ruleset{
		Name: "x", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{
			{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}},
			{ID: "2", Column: "email", Type: RuleTypeNormalize, Ops: []string{"lowercase"}},
			{ID: "3", Column: "country", Type: RuleTypeImpute, Params: map[string]string{"from_column": "country_raw"}},
		},
	}
	got := rs.Columns()
	want := map[string]bool{"email": true, "country": true, "country_raw": true}
	if len(got) != len(want) {
		t.Fatalf("Columns() = %v, want 3 distinct", got)
	}
	for _, c := range got {
		if !want[c] {
			t.Errorf("unexpected column %q", c)
		}
	}

	imputeNilParams := Ruleset{
		Name: "x", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{
			{ID: "x", Column: "c", Type: RuleTypeImpute},
		},
	}
	got = imputeNilParams.Columns()
	if len(got) != 1 || got[0] != "c" {
		t.Errorf("Columns() with nil impute Params = %v, want [c]", got)
	}
}
