package cleanse

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeSchema struct {
	cols map[string]core.SchemaColumn
	err  error
}

func (f fakeSchema) Column(_, _, column string) (core.SchemaColumn, bool, error) {
	if f.err != nil {
		return core.SchemaColumn{}, false, f.err
	}
	c, ok := f.cols[column]
	return c, ok, nil
}

func newFakeSchema() fakeSchema {
	return fakeSchema{cols: map[string]core.SchemaColumn{
		"email":      {Name: "email", DataType: "text", Nullable: true},
		"signup":     {Name: "signup", DataType: "text", Nullable: true},
		"country":    {Name: "country", DataType: "text", Nullable: true},
		"amount":     {Name: "amount", DataType: "numeric", Nullable: false},
		"created_at": {Name: "created_at", DataType: "timestamp", Nullable: false},
	}}
}

func TestValidatorAcceptsValidRuleset(t *testing.T) {
	v, err := NewValidator(newFakeSchema(), NewReferenceRegistry())
	if err != nil {
		t.Fatal(err)
	}
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{
			{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim", "lowercase"}},
			{ID: "2", Column: "signup", Type: RuleTypeCoerce, Params: map[string]string{"to": "date", "from_format": "MM/DD/YYYY"}},
			{ID: "3", Column: "country", Type: RuleTypeStandardize, Reference: "iso_3166_alpha2"},
		},
	}
	if err := v.Validate(rs); err != nil {
		t.Fatalf("valid ruleset rejected: %v", err)
	}
}

func TestValidatorRejects(t *testing.T) {
	v, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	mk := func(r Rule) Ruleset {
		return Ruleset{Name: "r", Target: Target{Source: "s", Object: "o"}, Rules: []Rule{r}}
	}
	cases := map[string]Ruleset{
		"unknown column":  mk(Rule{ID: "1", Column: "ghost", Type: RuleTypeNormalize, Ops: []string{"trim"}}),
		"type-incompat":   mk(Rule{ID: "2", Column: "amount", Type: RuleTypeCoerce, Params: map[string]string{"to": "date", "from_format": "MM/DD/YYYY"}}),
		"unknown ref":     mk(Rule{ID: "3", Column: "country", Type: RuleTypeStandardize, Reference: "nope"}),
		"impute bad from": mk(Rule{ID: "4", Column: "country", Type: RuleTypeImpute, Params: map[string]string{"from_column": "ghost"}}),
	}
	for name, rs := range cases {
		err := v.Validate(rs)
		var ce *core.Error
		if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
			t.Errorf("%s: want CLEANSE_RULE_INVALID, got %v", name, err)
		}
	}
}

func TestNewValidatorNilSeams(t *testing.T) {
	if _, err := NewValidator(nil, NewReferenceRegistry()); err == nil {
		t.Error("nil schema must be rejected")
	}
	if _, err := NewValidator(newFakeSchema(), nil); err == nil {
		t.Error("nil refs must be rejected")
	}
}

func TestNewValidatorNilSeamErrorCode(t *testing.T) {
	var ce *core.Error
	_, err := NewValidator(nil, NewReferenceRegistry())
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("nil schema: want INVALID_QUERY, got %v", err)
	}
	_, err = NewValidator(newFakeSchema(), nil)
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("nil refs: want INVALID_QUERY, got %v", err)
	}
}

type timestampSchema struct{ fakeSchema }

func (s timestampSchema) Column(_, _, column string) (core.SchemaColumn, bool, error) {
	extra := map[string]core.SchemaColumn{
		"ts":   {Name: "ts", DataType: "timestamp", Nullable: true},
		"flag": {Name: "flag", DataType: "boolean", Nullable: true},
	}
	if col, ok := extra[column]; ok {
		return col, true, nil
	}
	return s.fakeSchema.Column("", "", column)
}

func TestValidatorSchemaLookupError(t *testing.T) {
	errSchema := fakeSchema{err: errors.New("lookup failure")}
	v, _ := NewValidator(errSchema, NewReferenceRegistry())
	rs := Ruleset{
		Name: "r", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
	}
	if err := v.Validate(rs); err == nil {
		t.Error("schema lookup error must propagate")
	}
}

func TestValidatorCoercibleToBranches(t *testing.T) {
	v, _ := NewValidator(timestampSchema{newFakeSchema()}, NewReferenceRegistry())

	rs := Ruleset{
		Name: "r", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "1", Column: "ts", Type: RuleTypeCoerce, Params: map[string]string{"to": "date", "from_format": "YYYY-MM-DD"}}},
	}
	if err := v.Validate(rs); err != nil {
		t.Errorf("temporal->date should be valid: %v", err)
	}

	rs2 := Ruleset{
		Name: "r2", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "2", Column: "ts", Type: RuleTypeCoerce, Params: map[string]string{"to": "int"}}},
	}
	err2 := v.Validate(rs2)
	var ce *core.Error
	if !errors.As(err2, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("temporal->int should be invalid: %v", err2)
	}

	rs3 := Ruleset{
		Name: "r3", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "3", Column: "flag", Type: RuleTypeCoerce, Params: map[string]string{"to": "bool"}}},
	}
	if err := v.Validate(rs3); err != nil {
		t.Errorf("bool->bool should be valid: %v", err)
	}

	rs4 := Ruleset{
		Name: "r4", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "4", Column: "flag", Type: RuleTypeCoerce, Params: map[string]string{"to": "int"}}},
	}
	err4 := v.Validate(rs4)
	if !errors.As(err4, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("bool->int should be invalid: %v", err4)
	}
}

type numericSchema struct{}

func (numericSchema) Column(_, _, column string) (core.SchemaColumn, bool, error) {
	if column == "amount" {
		return core.SchemaColumn{Name: "amount", DataType: "numeric", Nullable: false}, true, nil
	}
	return core.SchemaColumn{}, false, nil
}

func TestValidatorCoercibleToNumericIncompatible(t *testing.T) {
	v, _ := NewValidator(numericSchema{}, NewReferenceRegistry())
	rs := Ruleset{
		Name: "r", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "1", Column: "amount", Type: RuleTypeCoerce, Params: map[string]string{"to": "date", "from_format": "YYYY-MM-DD"}}},
	}
	var ce *core.Error
	if err := v.Validate(rs); !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("numeric->date should be invalid: %v", err)
	}
}
