package dynamodb

import (
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ExprNames map[string]string

type ExprValues map[string]AttrValue

// Identifiers go through #nN names and literals through :vN values, so emitted
// expressions never contain caller-supplied bytes. Not safe for concurrent use.
type ExprBuilder struct {
	names      ExprNames
	nameLookup map[string]string

	values ExprValues

	nameSeq  int
	valueSeq int
}

func NewExprBuilder() *ExprBuilder {
	return &ExprBuilder{
		names:      ExprNames{},
		nameLookup: map[string]string{},
		values:     ExprValues{},
	}
}

// Returned by reference; do not mutate.
func (b *ExprBuilder) Names() ExprNames { return b.names }

// Returned by reference; do not mutate.
func (b *ExprBuilder) Values() ExprValues { return b.values }

// Names are deduplicated; values never are, since aliasing operands would change semantics.
func (b *ExprBuilder) AddName(ident string) string {
	if existing, ok := b.nameLookup[ident]; ok {
		return existing
	}
	placeholder := "#n" + strconv.Itoa(b.nameSeq)
	b.nameSeq++
	b.names[placeholder] = ident
	b.nameLookup[ident] = placeholder
	return placeholder
}

func (b *ExprBuilder) AddValue(v AttrValue) string {
	placeholder := ":v" + strconv.Itoa(b.valueSeq)
	b.valueSeq++
	b.values[placeholder] = v
	return placeholder
}

// Accepts only a full primary-key equality: GetItem/DeleteItem/UpdateItem take
// nothing else, so other shapes must route to Query or Scan.
func BuildKey(filter core.FilterDoc, pkName, skName string) (map[string]AttrValue, error) {
	root := filter.Root

	if skName == "" {
		if root.Op != core.FilterOpEq || root.Field != pkName {
			return nil, core.New(core.INVALID_QUERY, "dynamodb_expr_key_not_equality")
		}
		if len(root.Values) == 0 {
			return nil, core.New(core.INVALID_QUERY, "dynamodb_expr_key_not_equality")
		}
		pkAttr, err := FilterValueToAttr(root.Values[0])
		if err != nil {
			return nil, err
		}
		return map[string]AttrValue{pkName: pkAttr}, nil
	}

	if root.Op != core.FilterOpAnd || len(root.Children) != 2 {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_expr_key_not_equality")
	}
	pkVal, skVal, ok := matchCompositeKeyChildren(root.Children, pkName, skName)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_expr_key_not_equality")
	}
	pkAttr, err := FilterValueToAttr(pkVal)
	if err != nil {
		return nil, err
	}
	skAttr, err := FilterValueToAttr(skVal)
	if err != nil {
		return nil, err
	}
	return map[string]AttrValue{pkName: pkAttr, skName: skAttr}, nil
}

func matchCompositeKeyChildren(children []core.FilterNode, pkName, skName string) (core.FilterValue, core.FilterValue, bool) {
	if len(children) != 2 {
		return core.FilterValue{}, core.FilterValue{}, false
	}
	c0, c1 := children[0], children[1]
	if !isEqLeaf(c0) || !isEqLeaf(c1) {
		return core.FilterValue{}, core.FilterValue{}, false
	}
	switch {
	case c0.Field == pkName && c1.Field == skName:
		return c0.Values[0], c1.Values[0], true
	case c0.Field == skName && c1.Field == pkName:
		return c1.Values[0], c0.Values[0], true
	}
	return core.FilterValue{}, core.FilterValue{}, false
}

func isEqLeaf(n core.FilterNode) bool {
	return n.Op == core.FilterOpEq && n.Field != "" && len(n.Values) == 1
}

func BuildKeyCondition(filter core.FilterDoc, pkName, skName string) (string, ExprNames, ExprValues, error) {
	root := filter.Root
	b := NewExprBuilder()

	if root.Op == core.FilterOpEq {
		if root.Field != pkName {
			return "", nil, nil, core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
		}
		expr, err := emitPKEquality(b, pkName, root)
		if err != nil {
			return "", nil, nil, err
		}
		return expr, b.Names(), b.Values(), nil
	}

	if root.Op != core.FilterOpAnd || len(root.Children) != 2 {
		return "", nil, nil, core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
	}

	pkChild, skChild, ok := classifyKeyCondChildren(root.Children, pkName, skName)
	if !ok {
		return "", nil, nil, core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
	}

	pkPart, err := emitPKEquality(b, pkName, pkChild)
	if err != nil {
		return "", nil, nil, err
	}
	skPart, err := emitSKRange(b, skName, skChild)
	if err != nil {
		return "", nil, nil, err
	}
	return pkPart + " AND " + skPart, b.Names(), b.Values(), nil
}

func classifyKeyCondChildren(children []core.FilterNode, pkName, skName string) (core.FilterNode, core.FilterNode, bool) {
	c0, c1 := children[0], children[1]
	switch {
	case c0.Field == pkName && c1.Field == skName && c0.Op == core.FilterOpEq:
		return c0, c1, true
	case c1.Field == pkName && c0.Field == skName && c1.Op == core.FilterOpEq:
		return c1, c0, true
	}
	return core.FilterNode{}, core.FilterNode{}, false
}

func emitPKEquality(b *ExprBuilder, pkName string, node core.FilterNode) (string, error) {
	if node.Op != core.FilterOpEq || node.Field != pkName || len(node.Values) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
	}
	a, err := FilterValueToAttr(node.Values[0])
	if err != nil {
		return "", err
	}
	return b.AddName(pkName) + " = " + b.AddValue(a), nil
}

func emitSKRange(b *ExprBuilder, skName string, node core.FilterNode) (string, error) {
	if node.Field != skName {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
	}
	nph := b.AddName(skName)

	switch node.Op {
	case core.FilterOpEq:
		return emitSKBinary(b, nph, node, "=")
	case core.FilterOpLt:
		return emitSKBinary(b, nph, node, "<")
	case core.FilterOpLe:
		return emitSKBinary(b, nph, node, "<=")
	case core.FilterOpGt:
		return emitSKBinary(b, nph, node, ">")
	case core.FilterOpGe:
		return emitSKBinary(b, nph, node, ">=")
	case core.FilterOpBetween:
		if len(node.Values) < 2 {
			return "", core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
		}
		lo, err := FilterValueToAttr(node.Values[0])
		if err != nil {
			return "", err
		}
		hi, err := FilterValueToAttr(node.Values[1])
		if err != nil {
			return "", err
		}
		return nph + " BETWEEN " + b.AddValue(lo) + " AND " + b.AddValue(hi), nil
	case core.FilterOpRegex:
		prefix, ok := regexAsBeginsWith(node)
		if !ok {
			return "", core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
		}
		return "begins_with(" + nph + ", " + b.AddValue(stringAttr(prefix)) + ")", nil
	}
	return "", core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
}

func emitSKBinary(b *ExprBuilder, nph string, node core.FilterNode, op string) (string, error) {
	if len(node.Values) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_keycond_unsupported_op")
	}
	a, err := FilterValueToAttr(node.Values[0])
	if err != nil {
		return "", err
	}
	return nph + " " + op + " " + b.AddValue(a), nil
}

// A nil or unspecified filter returns empty output so callers can omit FilterExpression.
func BuildFilterExpression(filter core.FilterDoc) (string, ExprNames, ExprValues, error) {
	if filter.Root.Op == core.FilterOpUnspecified {
		return "", nil, nil, nil
	}
	b := NewExprBuilder()
	expr, err := emitFilterNode(b, filter.Root)
	if err != nil {
		return "", nil, nil, err
	}
	return expr, b.Names(), b.Values(), nil
}

func emitFilterNode(b *ExprBuilder, node core.FilterNode) (string, error) {
	switch node.Op {
	case core.FilterOpEq:
		return emitBinary(b, node, "=")
	case core.FilterOpNe:
		return emitBinary(b, node, "<>")
	case core.FilterOpLt:
		return emitBinary(b, node, "<")
	case core.FilterOpLe:
		return emitBinary(b, node, "<=")
	case core.FilterOpGt:
		return emitBinary(b, node, ">")
	case core.FilterOpGe:
		return emitBinary(b, node, ">=")
	case core.FilterOpIn:
		return emitIn(b, node)
	case core.FilterOpBetween:
		return emitBetween(b, node)
	case core.FilterOpExists:
		return emitExists(b, node)
	case core.FilterOpRegex:
		return emitRegex(b, node)
	case core.FilterOpAnd:
		return emitJunction(b, node, "AND")
	case core.FilterOpOr:
		return emitJunction(b, node, "OR")
	case core.FilterOpNot:
		return emitNot(b, node)
	}
	return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
}

func emitBinary(b *ExprBuilder, node core.FilterNode, op string) (string, error) {
	if node.Field == "" || len(node.Values) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	a, err := FilterValueToAttr(node.Values[0])
	if err != nil {
		return "", err
	}
	return b.AddName(node.Field) + " " + op + " " + b.AddValue(a), nil
}

func emitIn(b *ExprBuilder, node core.FilterNode) (string, error) {
	if node.Field == "" || len(node.Values) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	parts := make([]string, 0, len(node.Values))
	for _, v := range node.Values {
		a, err := FilterValueToAttr(v)
		if err != nil {
			return "", err
		}
		parts = append(parts, b.AddValue(a))
	}
	return b.AddName(node.Field) + " IN (" + strings.Join(parts, ", ") + ")", nil
}

func emitBetween(b *ExprBuilder, node core.FilterNode) (string, error) {
	if node.Field == "" || len(node.Values) < 2 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	lo, err := FilterValueToAttr(node.Values[0])
	if err != nil {
		return "", err
	}
	hi, err := FilterValueToAttr(node.Values[1])
	if err != nil {
		return "", err
	}
	return b.AddName(node.Field) + " BETWEEN " + b.AddValue(lo) + " AND " + b.AddValue(hi), nil
}

func emitExists(b *ExprBuilder, node core.FilterNode) (string, error) {
	if node.Field == "" || len(node.Values) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	if node.Values[0].Kind() != core.FilterKindBool {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	raw, _ := core.UnwrapPlaintext(node.Values[0])
	b2, _ := raw.(bool)
	fn := "attribute_not_exists"
	if b2 {
		fn = "attribute_exists"
	}
	return fn + "(" + b.AddName(node.Field) + ")", nil
}

func emitRegex(b *ExprBuilder, node core.FilterNode) (string, error) {
	if node.Field == "" || len(node.Values) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	if node.Values[0].Kind() != core.FilterKindString {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	if prefix, ok := regexAsBeginsWith(node); ok {
		return "begins_with(" + b.AddName(node.Field) + ", " + b.AddValue(stringAttr(prefix)) + ")", nil
	}
	if substr, ok := regexAsContains(node); ok {
		return "contains(" + b.AddName(node.Field) + ", " + b.AddValue(stringAttr(substr)) + ")", nil
	}
	return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
}

func emitJunction(b *ExprBuilder, node core.FilterNode, op string) (string, error) {
	if len(node.Children) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	parts := make([]string, 0, len(node.Children))
	for _, child := range node.Children {
		sub, err := emitFilterNode(b, child)
		if err != nil {
			return "", err
		}
		parts = append(parts, "("+sub+")")
	}
	return strings.Join(parts, " "+op+" "), nil
}

func emitNot(b *ExprBuilder, node core.FilterNode) (string, error) {
	if len(node.Children) == 0 {
		return "", core.New(core.INVALID_QUERY, "dynamodb_expr_filter_unsupported_op")
	}
	inner, err := emitFilterNode(b, node.Children[0])
	if err != nil {
		return "", err
	}
	return "NOT (" + inner + ")", nil
}

func regexAsBeginsWith(node core.FilterNode) (string, bool) {
	raw, _ := core.UnwrapPlaintext(node.Values[0])
	pat, _ := raw.(string)
	if !strings.HasPrefix(pat, "^") {
		return "", false
	}
	body := pat[1:]
	if body == "" || containsRegexMetachar(body) {
		return "", false
	}
	return body, true
}

func regexAsContains(node core.FilterNode) (string, bool) {
	raw, _ := core.UnwrapPlaintext(node.Values[0])
	pat, _ := raw.(string)
	if pat == "" {
		return "", false
	}
	if containsRegexMetachar(pat) {
		return "", false
	}
	return pat, true
}

func containsRegexMetachar(s string) bool {
	for _, r := range s {
		switch r {
		case '.', '*', '+', '?', '|', '(', ')', '[', ']', '{', '}',
			'\\', '^', '$':
			return true
		}
	}
	return false
}

func stringAttr(s string) AttrValue {
	cp := s
	return AttrValue{S: &cp}
}

// No comma between the SET and REMOVE groups: DynamoDB rejects one.
func BuildUpdate(record map[string]core.FilterValue) (string, ExprNames, ExprValues, error) {
	if len(record) == 0 {
		return "", nil, nil, core.New(core.INVALID_QUERY, "dynamodb_expr_update_empty_record")
	}

	b := NewExprBuilder()

	keys := sortedRecordKeys(record)

	setClauses := make([]string, 0, len(keys))
	removeClauses := make([]string, 0, len(keys))

	for _, k := range keys {
		fv := record[k]
		if fv.Kind() == core.FilterKindNull {
			removeClauses = append(removeClauses, b.AddName(k))
			continue
		}
		a, err := FilterValueToAttr(fv)
		if err != nil {
			return "", nil, nil, err
		}
		setClauses = append(setClauses, b.AddName(k)+" = "+b.AddValue(a))
	}

	var parts []string
	if len(setClauses) > 0 {
		parts = append(parts, "SET "+strings.Join(setClauses, ", "))
	}
	if len(removeClauses) > 0 {
		parts = append(parts, "REMOVE "+strings.Join(removeClauses, ", "))
	}
	return strings.Join(parts, " "), b.Names(), b.Values(), nil
}

func sortedRecordKeys(record map[string]core.FilterValue) []string {
	keys := make([]string, 0, len(record))
	for k := range record {
		keys = append(keys, k)
	}
	// Insertion sort: records are small.
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j-1] > keys[j]; j-- {
			keys[j-1], keys[j] = keys[j], keys[j-1]
		}
	}
	return keys
}

// FilterValue redacts on String(); core.UnwrapPlaintext is the only way to read it.
func FilterValueToAttr(v core.FilterValue) (AttrValue, error) {
	switch v.Kind() {
	case core.FilterKindNull:
		t := true
		return AttrValue{NULL: &t}, nil
	case core.FilterKindString:
		raw, _ := core.UnwrapPlaintext(v)
		s, ok := raw.(string)
		if !ok {
			return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
		}
		return stringAttr(s), nil
	case core.FilterKindInt64:
		raw, _ := core.UnwrapPlaintext(v)
		n, ok := raw.(int64)
		if !ok {
			return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
		}
		s := strconv.FormatInt(n, 10)
		return AttrValue{N: &s}, nil
	case core.FilterKindFloat64:
		raw, _ := core.UnwrapPlaintext(v)
		f, ok := raw.(float64)
		if !ok {
			return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
		}
		// 'g' with -1 precision matches the SDK's numeric encoding.
		s := strconv.FormatFloat(f, 'g', -1, 64)
		return AttrValue{N: &s}, nil
	case core.FilterKindBool:
		raw, _ := core.UnwrapPlaintext(v)
		b, ok := raw.(bool)
		if !ok {
			return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
		}
		bb := b
		return AttrValue{BOOL: &bb}, nil
	case core.FilterKindBytes:
		raw, _ := core.UnwrapPlaintext(v)
		bs, ok := raw.([]byte)
		if !ok {
			return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
		}
		cp := make([]byte, len(bs))
		copy(cp, bs)
		return AttrValue{B: cp}, nil
	case core.FilterKindTime:
		raw, _ := core.UnwrapPlaintext(v)
		t, ok := raw.(time.Time)
		if !ok {
			return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
		}
		// RFC 3339 with nanoseconds; fmt's default time format is not RFC 3339.
		s := t.UTC().Format(time.RFC3339Nano)
		return AttrValue{S: &s}, nil
	}
	return AttrValue{}, core.New(core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
}
