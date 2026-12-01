package mongodb

import (
	"regexp"
	"sort"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func BuildFilterBSON(doc core.FilterDoc) (map[string]any, error) {
	if doc.Root.Op == core.FilterOpUnspecified {
		return map[string]any{}, nil
	}
	return translateNode(doc.Root)
}

func translateNode(node core.FilterNode) (map[string]any, error) {
	switch node.Op {
	case core.FilterOpEq:
		return translateEq(node)

	case core.FilterOpNe:
		return translateBinaryComp(node, "$ne")

	case core.FilterOpLt:
		return translateBinaryComp(node, "$lt")

	case core.FilterOpLe:
		return translateBinaryComp(node, "$lte")

	case core.FilterOpGt:
		return translateBinaryComp(node, "$gt")

	case core.FilterOpGe:
		return translateBinaryComp(node, "$gte")

	case core.FilterOpIn:
		return translateInSet(node, "$in")

	case core.FilterOpNotIn:
		return translateInSet(node, "$nin")

	case core.FilterOpAnd:
		return translateJunction(node, "$and")

	case core.FilterOpOr:
		return translateJunction(node, "$or")

	case core.FilterOpNot:
		return translateNot(node)

	case core.FilterOpExists:
		return translateExists(node)

	case core.FilterOpRegex:
		return translateRegex(node)

	case core.FilterOpBetween:
		return translateBetween(node)

	default:
		return nil, core.New(core.INVALID_QUERY, "unknown_filter_op")
	}
}

func translateEq(node core.FilterNode) (map[string]any, error) {
	if err := validateField(node.Field); err != nil {
		return nil, err
	}
	if len(node.Values) == 0 {
		return nil, core.New(core.INVALID_QUERY, "comparison_missing_value")
	}
	v, err := unwrapValue(node.Values[0])
	if err != nil {
		return nil, err
	}
	return map[string]any{node.Field: v}, nil
}

func translateBinaryComp(node core.FilterNode, op string) (map[string]any, error) {
	if err := validateField(node.Field); err != nil {
		return nil, err
	}
	if len(node.Values) == 0 {
		return nil, core.New(core.INVALID_QUERY, "comparison_missing_value")
	}
	v, err := unwrapValue(node.Values[0])
	if err != nil {
		return nil, err
	}
	return map[string]any{node.Field: map[string]any{op: v}}, nil
}

func translateInSet(node core.FilterNode, op string) (map[string]any, error) {
	if err := validateField(node.Field); err != nil {
		return nil, err
	}
	if len(node.Values) == 0 {
		return nil, core.New(core.INVALID_QUERY, "in_missing_values")
	}
	out := make([]any, 0, len(node.Values))
	for _, v := range node.Values {
		uv, err := unwrapValue(v)
		if err != nil {
			return nil, err
		}
		out = append(out, uv)
	}
	return map[string]any{node.Field: map[string]any{op: out}}, nil
}

func translateJunction(node core.FilterNode, op string) (map[string]any, error) {
	out := make([]any, 0, len(node.Children))
	for _, child := range node.Children {
		sub, err := translateNode(child)
		if err != nil {
			return nil, err
		}
		out = append(out, sub)
	}
	return map[string]any{op: out}, nil
}

func translateNot(node core.FilterNode) (map[string]any, error) {
	if len(node.Children) == 0 {
		return nil, core.New(core.INVALID_QUERY, "not_missing_child")
	}
	child := node.Children[0]

	field, inner, err := translateNotInner(child)
	if err != nil {
		return nil, err
	}
	return map[string]any{field: map[string]any{"$not": inner}}, nil
}

func translateNotInner(child core.FilterNode) (string, map[string]any, error) {
	if err := validateField(child.Field); err != nil {
		return "", nil, err
	}

	switch child.Op {
	case core.FilterOpEq:
		if len(child.Values) == 0 {
			return "", nil, core.New(core.INVALID_QUERY, "comparison_missing_value")
		}
		v, err := unwrapValue(child.Values[0])
		if err != nil {
			return "", nil, err
		}
		// Explicit $eq: the implicit {field: value} form cannot live inside $not.
		return child.Field, map[string]any{"$eq": v}, nil

	case core.FilterOpNe:
		return notInnerBinary(child, "$ne")
	case core.FilterOpLt:
		return notInnerBinary(child, "$lt")
	case core.FilterOpLe:
		return notInnerBinary(child, "$lte")
	case core.FilterOpGt:
		return notInnerBinary(child, "$gt")
	case core.FilterOpGe:
		return notInnerBinary(child, "$gte")

	case core.FilterOpRegex:
		doc, err := translateRegexBody(child)
		if err != nil {
			return "", nil, err
		}
		return child.Field, doc, nil

	default:
		return "", nil, core.New(core.INVALID_QUERY, "not_requires_comparison")
	}
}

func notInnerBinary(child core.FilterNode, op string) (string, map[string]any, error) {
	if len(child.Values) == 0 {
		return "", nil, core.New(core.INVALID_QUERY, "comparison_missing_value")
	}
	v, err := unwrapValue(child.Values[0])
	if err != nil {
		return "", nil, err
	}
	return child.Field, map[string]any{op: v}, nil
}

func translateExists(node core.FilterNode) (map[string]any, error) {
	if err := validateField(node.Field); err != nil {
		return nil, err
	}
	if len(node.Values) == 0 {
		return nil, core.New(core.INVALID_QUERY, "exists_missing_value")
	}
	if node.Values[0].Kind() != core.FilterKindBool {
		return nil, core.New(core.INVALID_QUERY, "exists_requires_bool")
	}
	v, err := unwrapValue(node.Values[0])
	if err != nil {
		return nil, err
	}
	return map[string]any{node.Field: map[string]any{"$exists": v}}, nil
}

func translateRegex(node core.FilterNode) (map[string]any, error) {
	if err := validateField(node.Field); err != nil {
		return nil, err
	}
	body, err := translateRegexBody(node)
	if err != nil {
		return nil, err
	}
	return map[string]any{node.Field: body}, nil
}

func translateRegexBody(node core.FilterNode) (map[string]any, error) {
	if len(node.Values) == 0 {
		return nil, core.New(core.INVALID_QUERY, "regex_missing_pattern")
	}
	if node.Values[0].Kind() != core.FilterKindString {
		return nil, core.New(core.INVALID_QUERY, "regex_pattern_must_be_string")
	}
	rawPat, _ := core.UnwrapPlaintext(node.Values[0])
	pattern, _ := rawPat.(string)

	// $regex runs no JavaScript, and RE2 rejects catastrophic-backtracking patterns.
	if _, err := regexp.Compile(pattern); err != nil {
		return nil, core.New(core.INVALID_QUERY, "regex_invalid_pattern")
	}

	opts := ""
	if len(node.Values) > 1 {
		if node.Values[1].Kind() != core.FilterKindString {
			return nil, core.New(core.INVALID_QUERY, "regex_options_must_be_string")
		}
		rawOpt, _ := core.UnwrapPlaintext(node.Values[1])
		opts, _ = rawOpt.(string)
		if err := validateRegexOptions(opts); err != nil {
			return nil, err
		}
	}

	return map[string]any{"$regex": pattern, "$options": opts}, nil
}

func validateRegexOptions(opts string) error {
	for _, r := range opts {
		if r != 'i' && r != 'm' && r != 's' && r != 'x' {
			return core.New(core.INVALID_QUERY, "regex_unknown_option")
		}
	}
	return nil
}

func translateBetween(node core.FilterNode) (map[string]any, error) {
	if err := validateField(node.Field); err != nil {
		return nil, err
	}
	if len(node.Values) < 2 {
		return nil, core.New(core.INVALID_QUERY, "between_needs_two_values")
	}
	lo, err := unwrapValue(node.Values[0])
	if err != nil {
		return nil, err
	}
	hi, err := unwrapValue(node.Values[1])
	if err != nil {
		return nil, err
	}
	return map[string]any{node.Field: map[string]any{
		"$gte": lo,
		"$lte": hi,
	}}, nil
}

func validateField(name string) error {
	if name == "" {
		return core.New(core.INVALID_QUERY, "empty_field")
	}
	if strings.ContainsRune(name, '\x00') {
		return core.New(core.INVALID_QUERY, "forbidden_field_null")
	}
	for _, seg := range strings.Split(name, ".") {
		if seg == "" {
			return core.New(core.INVALID_QUERY, "empty_field_segment")
		}
		if strings.HasPrefix(seg, "$") {
			return core.New(core.INVALID_QUERY, "forbidden_field_prefix")
		}
	}
	return nil
}

func unwrapValue(v core.FilterValue) (any, error) {
	if v.Kind() == core.FilterKindUnspecified {
		return nil, core.New(core.INVALID_QUERY, "filter_value_unspecified")
	}
	if v.Kind() == core.FilterKindNull {
		return nil, nil
	}
	raw, ok := core.UnwrapPlaintext(v)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "filter_value_unspecified")
	}
	return raw, nil
}

func BuildAggregationPipelineBSON(agg core.Aggregation) ([]map[string]any, error) {
	if len(agg.Stages) == 0 {
		return []map[string]any{}, nil
	}
	out := make([]map[string]any, 0, len(agg.Stages))
	for _, stage := range agg.Stages {
		doc, err := translateStage(stage)
		if err != nil {
			return nil, err
		}
		out = append(out, doc)
	}
	return out, nil
}

func translateStage(s core.AggregationStage) (map[string]any, error) {
	switch s.Op {
	case core.AggregationOpMatch:
		return translateStageMatch(s)
	case core.AggregationOpProject:
		return translateStageProject(s)
	case core.AggregationOpGroup:
		return translateStageGroup(s)
	case core.AggregationOpSort:
		return translateStageSort(s)
	case core.AggregationOpLimit:
		return translateStageLimit(s)
	case core.AggregationOpSkip:
		return translateStageSkip(s)
	case core.AggregationOpUnwind:
		return translateStageUnwind(s)
	case core.AggregationOpAddFields:
		return translateStageAddFields(s)
	case core.AggregationOpCount:
		return translateStageCount(s)
	case core.AggregationOpUnspecified:
		return nil, core.New(core.INVALID_QUERY, "aggregation_stage_unspecified")
	default:
		return nil, core.New(core.INVALID_QUERY, "aggregation_stage_unknown")
	}
}

func translateStageMatch(s core.AggregationStage) (map[string]any, error) {
	body := make(map[string]any, len(s.Values))
	for _, field := range sortedValuesKeys(s.Values) {
		if err := validateField(field); err != nil {
			return nil, err
		}
		v, err := unwrapValue(s.Values[field])
		if err != nil {
			return nil, err
		}
		body[field] = v
	}
	return map[string]any{"$match": body}, nil
}

func translateStageProject(s core.AggregationStage) (map[string]any, error) {
	body := make(map[string]any, len(s.Values))
	for _, field := range sortedValuesKeys(s.Values) {
		if err := validateField(field); err != nil {
			return nil, err
		}
		fv := s.Values[field]
		if fv.Kind() != core.FilterKindBool {
			return nil, core.New(core.INVALID_QUERY, "project_value_must_be_bool")
		}
		v, err := unwrapValue(fv)
		if err != nil {
			return nil, err
		}
		if b, _ := v.(bool); b {
			body[field] = int32(1)
		} else {
			body[field] = int32(0)
		}
	}
	return map[string]any{"$project": body}, nil
}

func translateStageGroup(s core.AggregationStage) (map[string]any, error) {
	if err := validateField(s.Field); err != nil {
		return nil, err
	}
	body := map[string]any{"_id": "$" + s.Field}
	for _, key := range sortedValuesKeys(s.Values) {
		if key != "count" {
			return nil, core.New(core.INVALID_QUERY, "aggregation_accumulator_unsupported")
		}
		body[key] = map[string]any{"$sum": int32(1)}
	}
	return map[string]any{"$group": body}, nil
}

func translateStageSort(s core.AggregationStage) (map[string]any, error) {
	if err := validateField(s.Field); err != nil {
		return nil, err
	}
	dir := int32(1)
	if s.Direction == core.SortDesc {
		dir = -1
	}
	return map[string]any{"$sort": map[string]any{s.Field: dir}}, nil
}

func translateStageLimit(s core.AggregationStage) (map[string]any, error) {
	if s.N <= 0 {
		return nil, core.New(core.INVALID_QUERY, "aggregation_limit_invalid")
	}
	return map[string]any{"$limit": s.N}, nil
}

func translateStageSkip(s core.AggregationStage) (map[string]any, error) {
	if s.N < 0 {
		return nil, core.New(core.INVALID_QUERY, "aggregation_skip_invalid")
	}
	return map[string]any{"$skip": s.N}, nil
}

func translateStageUnwind(s core.AggregationStage) (map[string]any, error) {
	if err := validateField(s.Field); err != nil {
		return nil, err
	}
	return map[string]any{"$unwind": "$" + s.Field}, nil
}

func translateStageAddFields(s core.AggregationStage) (map[string]any, error) {
	body := make(map[string]any, len(s.Values))
	for _, field := range sortedValuesKeys(s.Values) {
		if err := validateField(field); err != nil {
			return nil, err
		}
		v, err := unwrapValue(s.Values[field])
		if err != nil {
			return nil, err
		}
		body[field] = v
	}
	return map[string]any{"$addFields": body}, nil
}

func translateStageCount(s core.AggregationStage) (map[string]any, error) {
	if err := validateField(s.Field); err != nil {
		return nil, err
	}
	return map[string]any{"$count": s.Field}, nil
}

func sortedValuesKeys(m map[string]core.FilterValue) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
