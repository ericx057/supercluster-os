package cleanse

import (
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Validator struct {
	schema SchemaResolver
	refs   ReferenceResolver
}

func NewValidator(schema SchemaResolver, refs ReferenceResolver) (*Validator, error) {
	if schema == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil schema resolver")
	}
	if refs == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil reference resolver")
	}
	return &Validator{schema: schema, refs: refs}, nil
}

func (v *Validator) Validate(rs Ruleset) error {
	if err := rs.Validate(); err != nil {
		return err
	}
	for _, r := range rs.Rules {
		col, ok, err := v.schema.Column(rs.Target.Source, rs.Target.Object, r.Column)
		if err != nil {
			return core.New(core.CLEANSE_RULE_INVALID, "cleanse: schema lookup failed")
		}
		if !ok {
			return core.New(core.CLEANSE_RULE_INVALID, "cleanse: unknown column reference")
		}
		if r.Type == RuleTypeCoerce && !coercibleTo(col.DataType, r.Params["to"]) {
			return core.New(core.CLEANSE_RULE_INVALID, "cleanse: type-incompatible coercion")
		}
		if r.Type == RuleTypeImpute {
			if from := r.Params["from_column"]; from != "" {
				if _, ok, err := v.schema.Column(rs.Target.Source, rs.Target.Object, from); err != nil || !ok {
					return core.New(core.CLEANSE_RULE_INVALID, "cleanse: unknown impute from_column")
				}
			}
		}
		if _, err := compile(r, v.refs); err != nil {
			return err
		}
	}
	return nil
}

func coercibleTo(dataType, to string) bool {
	dt := strings.ToLower(dataType)
	switch {
	case isTextType(dt):
		return true
	case isNumericType(dt):
		return to == "int" || to == "float" || to == "number"
	case isTemporalType(dt):
		return to == "date" || to == "datetime"
	case isBoolType(dt):
		return to == "bool"
	default:
		return true
	}
}

func isTextType(dt string) bool {
	return strings.Contains(dt, "text") || strings.Contains(dt, "char") || strings.Contains(dt, "string")
}

func isNumericType(dt string) bool {
	return strings.Contains(dt, "int") || strings.Contains(dt, "numeric") ||
		strings.Contains(dt, "decimal") || strings.Contains(dt, "float") ||
		strings.Contains(dt, "double") || strings.Contains(dt, "real")
}

func isTemporalType(dt string) bool {
	return strings.Contains(dt, "date") || strings.Contains(dt, "time")
}

func isBoolType(dt string) bool { return strings.Contains(dt, "bool") }
