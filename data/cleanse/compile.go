package cleanse

import (
	"regexp"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var knownNormalizeOps = map[string]bool{
	"trim": true, "lowercase": true, "uppercase": true,
	"collapse_whitespace": true, "strip_control": true, "to_valid_utf8": true,
}

var knownCoerceTargets = map[string]bool{
	"int": true, "float": true, "number": true,
	"bool": true, "date": true, "datetime": true,
}

func compile(r Rule, refs ReferenceResolver) (Transform, error) {
	switch r.Type {
	case RuleTypeNormalize:
		if len(r.Ops) == 0 {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: normalize requires ops")
		}
		for _, op := range r.Ops {
			if !knownNormalizeOps[op] {
				return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: unknown normalize op")
			}
		}
		return normalizeTransform{ops: append([]string(nil), r.Ops...)}, nil

	case RuleTypeCoerce:
		to := r.Params["to"]
		if !knownCoerceTargets[to] {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: unknown coerce target")
		}
		coerce := coerceTransform{to: to}
		if to == "date" || to == "datetime" {
			fromFormat := r.Params["from_format"]
			if fromFormat == "" {
				return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: coerce to date requires from_format")
			}
			coerce.fromLayout = strftimeToGoLayout(fromFormat)
		}
		return coerce, nil

	case RuleTypeStandardize:
		if r.Reference == "" {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: standardize requires reference")
		}
		if refs == nil || !refs.Has(r.Reference) {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: unknown reference set")
		}
		return standardizeTransform{setID: r.Reference, refs: refs}, nil

	case RuleTypeImpute:
		defaultValue := r.Params["default"]
		fromColumn := r.Params["from_column"]
		if defaultValue == "" && fromColumn == "" {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: impute requires default or from_column")
		}
		return imputeTransform{defaultValue: defaultValue, fromColumn: fromColumn}, nil

	case RuleTypeValidateQuarantine:
		pattern := r.Params["matches"]
		if pattern == "" {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: validate requires matches predicate")
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: invalid validate predicate")
		}
		return validateTransform{re: re}, nil

	default:
		return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: unspecified rule type")
	}
}
