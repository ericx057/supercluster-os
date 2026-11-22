package cleanse

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func wantInvalid(t *testing.T, _ Transform, err error) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Fatalf("want CLEANSE_RULE_INVALID, got %v", err)
	}
}

func TestCompileRoutesEachType(t *testing.T) {
	refs := NewReferenceRegistry()
	good := []Rule{
		{ID: "1", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}},
		{ID: "2", Column: "c", Type: RuleTypeCoerce, Params: map[string]string{"to": "int"}},
		{ID: "3", Column: "c", Type: RuleTypeCoerce, Params: map[string]string{"to": "date", "from_format": "MM/DD/YYYY"}},
		{ID: "4", Column: "c", Type: RuleTypeStandardize, Reference: "iso_3166_alpha2"},
		{ID: "5", Column: "c", Type: RuleTypeImpute, Params: map[string]string{"default": "x"}},
		{ID: "6", Column: "c", Type: RuleTypeValidateQuarantine, Params: map[string]string{"matches": "^a$"}},
	}
	for _, r := range good {
		tr, err := compile(r, refs)
		if err != nil || tr == nil {
			t.Errorf("compile %s: %v", r.Type, err)
		}
	}
}

func TestCompileRejectsBadConfig(t *testing.T) {
	refs := NewReferenceRegistry()
	tr, err := compile(Rule{ID: "1", Column: "c", Type: RuleTypeNormalize}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "2", Column: "c", Type: RuleTypeNormalize, Ops: []string{"bogus"}}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "3", Column: "c", Type: RuleTypeCoerce, Params: map[string]string{"to": "blob"}}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "4", Column: "c", Type: RuleTypeCoerce, Params: map[string]string{"to": "date"}}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "5", Column: "c", Type: RuleTypeStandardize, Reference: "nope"}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "6", Column: "c", Type: RuleTypeImpute}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "7", Column: "c", Type: RuleTypeValidateQuarantine, Params: map[string]string{"matches": "("}}, refs)
	wantInvalid(t, tr, err)
	tr, err = compile(Rule{ID: "8", Column: "c", Type: RuleTypeUnspecified}, refs)
	wantInvalid(t, tr, err)
}
