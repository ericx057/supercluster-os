package dynamodb_test

import (
	"errors"
	"math/rand"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

func TestExprBuilder_AddName_DedupesIdentifiers(t *testing.T) {
	b := dynamodb.NewExprBuilder()
	first := b.AddName("email")
	second := b.AddName("email")
	if first != second {
		t.Fatalf("AddName dedup failed: first=%q second=%q", first, second)
	}
	if len(b.Names()) != 1 {
		t.Fatalf("Names map size after dedup: got %d, want 1; map=%v", len(b.Names()), b.Names())
	}
	if got := b.Names()[first]; got != "email" {
		t.Fatalf("Names[%q] = %q, want %q", first, got, "email")
	}
}

func TestExprBuilder_AddValue_AlwaysFreshPlaceholder(t *testing.T) {
	b := dynamodb.NewExprBuilder()
	v := attrS("x")
	first := b.AddValue(v)
	second := b.AddValue(v)
	if first == second {
		t.Fatalf("AddValue interned identical literals: both got %q", first)
	}
	if len(b.Values()) != 2 {
		t.Fatalf("Values map size: got %d, want 2; map=%v", len(b.Values()), b.Values())
	}
}

func TestExprBuilder_NamesAndValuesReflectAdditions(t *testing.T) {
	b := dynamodb.NewExprBuilder()
	n0 := b.AddName("a")
	n1 := b.AddName("b")
	v0 := b.AddValue(attrN("1"))
	v1 := b.AddValue(attrN("2"))

	names := b.Names()
	if names[n0] != "a" || names[n1] != "b" {
		t.Fatalf("Names map mismatch: %v", names)
	}
	values := b.Values()
	if got, _ := unwrapN(values[v0]); got != "1" {
		t.Fatalf("Values[%q].N = %q, want %q", v0, got, "1")
	}
	if got, _ := unwrapN(values[v1]); got != "2" {
		t.Fatalf("Values[%q].N = %q, want %q", v1, got, "2")
	}
}

func TestBuildKey_HashOnly_EqOnPK_Succeeds(t *testing.T) {
	filter := core.FilterDoc{Root: leafEq("pk", core.NewStringFilterValue("alice"))}
	key, err := dynamodb.BuildKey(filter, "pk", "")
	if err != nil {
		t.Fatalf("BuildKey hash-only: unexpected error %v", err)
	}
	if got, _ := unwrapS(key["pk"]); got != "alice" {
		t.Fatalf("BuildKey hash-only: key[pk]=%q, want %q", got, "alice")
	}
	if len(key) != 1 {
		t.Fatalf("BuildKey hash-only: got %d entries, want 1", len(key))
	}
}

func TestBuildKey_Composite_AndEqEq_Succeeds(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			leafEq("pk", core.NewStringFilterValue("tenantA")),
			leafEq("sk", core.NewStringFilterValue("user#1")),
		},
	}}
	key, err := dynamodb.BuildKey(filter, "pk", "sk")
	if err != nil {
		t.Fatalf("BuildKey composite: unexpected error %v", err)
	}
	if len(key) != 2 {
		t.Fatalf("BuildKey composite: got %d entries, want 2", len(key))
	}
	if got, _ := unwrapS(key["pk"]); got != "tenantA" {
		t.Fatalf("BuildKey composite: key[pk]=%q want %q", got, "tenantA")
	}
	if got, _ := unwrapS(key["sk"]); got != "user#1" {
		t.Fatalf("BuildKey composite: key[sk]=%q want %q", got, "user#1")
	}
}

func TestBuildKey_HashOnly_NotEquality_Rejects(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpGt,
		Field:  "pk",
		Values: []core.FilterValue{core.NewInt64FilterValue(5)},
	}}
	_, err := dynamodb.BuildKey(filter, "pk", "")
	assertInvalidQueryToken(t, err, "dynamodb_expr_key_not_equality")
}

func TestBuildKey_MissingPK_Rejects(t *testing.T) {
	filter := core.FilterDoc{Root: leafEq("other", core.NewStringFilterValue("x"))}
	_, err := dynamodb.BuildKey(filter, "pk", "")
	assertInvalidQueryToken(t, err, "dynamodb_expr_key_not_equality")
}

func TestBuildKey_ExtraConditions_Rejects(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			leafEq("pk", core.NewStringFilterValue("a")),
			leafEq("sk", core.NewStringFilterValue("b")),
			leafEq("extra", core.NewStringFilterValue("c")),
		},
	}}
	_, err := dynamodb.BuildKey(filter, "pk", "sk")
	assertInvalidQueryToken(t, err, "dynamodb_expr_key_not_equality")
}

func TestBuildKeyCondition_PKOnly(t *testing.T) {
	filter := core.FilterDoc{Root: leafEq("pk", core.NewStringFilterValue("alice"))}
	expr, names, values, err := dynamodb.BuildKeyCondition(filter, "pk", "")
	if err != nil {
		t.Fatalf("BuildKeyCondition PK-only: unexpected error %v", err)
	}
	if !strings.Contains(expr, "=") || !strings.Contains(expr, "#") || !strings.Contains(expr, ":") {
		t.Fatalf("BuildKeyCondition PK-only: expected placeholder expression, got %q", expr)
	}
	if !hasNameMapping(names, "pk") {
		t.Fatalf("BuildKeyCondition PK-only: names did not register pk; got %v", names)
	}
	if !hasValueMapping(values, attrS("alice")) {
		t.Fatalf("BuildKeyCondition PK-only: values did not register \"alice\"; got %v", values)
	}
	if strings.Contains(expr, "alice") {
		t.Fatalf("BuildKeyCondition PK-only: literal leaked into expression %q", expr)
	}
}

func TestBuildKeyCondition_PKAndSKBetween(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			leafEq("pk", core.NewStringFilterValue("tenantA")),
			{
				Op:    core.FilterOpBetween,
				Field: "sk",
				Values: []core.FilterValue{
					core.NewInt64FilterValue(10),
					core.NewInt64FilterValue(20),
				},
			},
		},
	}}
	expr, names, values, err := dynamodb.BuildKeyCondition(filter, "pk", "sk")
	if err != nil {
		t.Fatalf("BuildKeyCondition PK+SK BETWEEN: unexpected error %v", err)
	}
	if !strings.Contains(strings.ToUpper(expr), "BETWEEN") {
		t.Fatalf("BuildKeyCondition PK+SK BETWEEN: expression missing BETWEEN; got %q", expr)
	}
	if !strings.Contains(strings.ToUpper(expr), "AND") {
		t.Fatalf("BuildKeyCondition PK+SK BETWEEN: expression missing AND; got %q", expr)
	}
	if !hasNameMapping(names, "pk") || !hasNameMapping(names, "sk") {
		t.Fatalf("BuildKeyCondition PK+SK BETWEEN: names missing pk/sk; got %v", names)
	}
	if !hasValueMapping(values, attrS("tenantA")) {
		t.Fatalf("BuildKeyCondition PK+SK BETWEEN: tenantA missing from values; got %v", values)
	}
	if !hasValueMapping(values, attrN("10")) || !hasValueMapping(values, attrN("20")) {
		t.Fatalf("BuildKeyCondition PK+SK BETWEEN: low/high missing from values; got %v", values)
	}
}

func TestBuildKeyCondition_SKBeginsWith(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			leafEq("pk", core.NewStringFilterValue("p")),
			{
				Op:     core.FilterOpRegex,
				Field:  "sk",
				Values: []core.FilterValue{core.NewStringFilterValue("^prefix-")},
			},
		},
	}}
	expr, _, values, err := dynamodb.BuildKeyCondition(filter, "pk", "sk")
	if err != nil {
		t.Fatalf("BuildKeyCondition SK begins_with: unexpected error %v", err)
	}
	if !strings.Contains(expr, "begins_with(") {
		t.Fatalf("BuildKeyCondition SK begins_with: expression missing begins_with; got %q", expr)
	}
	if !hasValueMapping(values, attrS("prefix-")) {
		t.Fatalf("BuildKeyCondition SK begins_with: literal \"prefix-\" missing from values; got %v", values)
	}
	if strings.Contains(expr, "prefix-") {
		t.Fatalf("BuildKeyCondition SK begins_with: literal leaked into expression %q", expr)
	}
}

func TestBuildKeyCondition_UnsupportedSKOp_Rejects(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			leafEq("pk", core.NewStringFilterValue("p")),
			{
				Op:     core.FilterOpIn,
				Field:  "sk",
				Values: []core.FilterValue{core.NewStringFilterValue("a"), core.NewStringFilterValue("b")},
			},
		},
	}}
	_, _, _, err := dynamodb.BuildKeyCondition(filter, "pk", "sk")
	assertInvalidQueryToken(t, err, "dynamodb_expr_keycond_unsupported_op")
}

func TestBuildFilterExpression_NilFilter_ReturnsEmpty(t *testing.T) {
	expr, names, values, err := dynamodb.BuildFilterExpression(core.FilterDoc{})
	if err != nil {
		t.Fatalf("BuildFilterExpression empty: unexpected error %v", err)
	}
	if expr != "" || names != nil || values != nil {
		t.Fatalf("BuildFilterExpression empty: want (\"\", nil, nil), got (%q, %v, %v)", expr, names, values)
	}
}

func TestBuildFilterExpression_EQ(t *testing.T) {
	expr, _, values, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: leafEq("name", core.NewStringFilterValue("alice")),
	})
	if err != nil {
		t.Fatalf("EQ: unexpected error %v", err)
	}
	if !strings.Contains(expr, "=") {
		t.Fatalf("EQ: expression missing \"=\"; got %q", expr)
	}
	if !hasValueMapping(values, attrS("alice")) {
		t.Fatalf("EQ: value mapping missing; got %v", values)
	}
	if strings.Contains(expr, "alice") {
		t.Fatalf("EQ: literal leaked; expr=%q", expr)
	}
}

func TestBuildFilterExpression_NE(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:     core.FilterOpNe,
			Field:  "name",
			Values: []core.FilterValue{core.NewStringFilterValue("x")},
		},
	})
	if err != nil {
		t.Fatalf("NE: unexpected error %v", err)
	}
	if !strings.Contains(expr, "<>") {
		t.Fatalf("NE: expression missing \"<>\"; got %q", expr)
	}
}

func TestBuildFilterExpression_LT_LE_GT_GE(t *testing.T) {
	tcases := []struct {
		op     core.FilterOp
		expect string
	}{
		{core.FilterOpLt, "<"},
		{core.FilterOpLe, "<="},
		{core.FilterOpGt, ">"},
		{core.FilterOpGe, ">="},
	}
	for _, tc := range tcases {
		tc := tc
		t.Run(tc.expect, func(t *testing.T) {
			expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
				Root: core.FilterNode{
					Op:     tc.op,
					Field:  "age",
					Values: []core.FilterValue{core.NewInt64FilterValue(7)},
				},
			})
			if err != nil {
				t.Fatalf("%v: unexpected error %v", tc.op, err)
			}
			if !strings.Contains(expr, tc.expect) {
				t.Fatalf("%v: expr=%q missing %q", tc.op, expr, tc.expect)
			}
		})
	}
}

func TestBuildFilterExpression_IN(t *testing.T) {
	expr, _, values, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:    core.FilterOpIn,
			Field: "color",
			Values: []core.FilterValue{
				core.NewStringFilterValue("red"),
				core.NewStringFilterValue("green"),
			},
		},
	})
	if err != nil {
		t.Fatalf("IN: unexpected error %v", err)
	}
	if !strings.Contains(strings.ToUpper(expr), " IN ") && !strings.Contains(strings.ToUpper(expr), " IN(") {
		t.Fatalf("IN: expr missing IN keyword; got %q", expr)
	}
	if !hasValueMapping(values, attrS("red")) || !hasValueMapping(values, attrS("green")) {
		t.Fatalf("IN: values missing; got %v", values)
	}
}

func TestBuildFilterExpression_BETWEEN(t *testing.T) {
	expr, _, values, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:    core.FilterOpBetween,
			Field: "age",
			Values: []core.FilterValue{
				core.NewInt64FilterValue(10),
				core.NewInt64FilterValue(20),
			},
		},
	})
	if err != nil {
		t.Fatalf("BETWEEN: unexpected error %v", err)
	}
	if !strings.Contains(strings.ToUpper(expr), "BETWEEN") {
		t.Fatalf("BETWEEN: expr=%q missing BETWEEN", expr)
	}
	if !hasValueMapping(values, attrN("10")) || !hasValueMapping(values, attrN("20")) {
		t.Fatalf("BETWEEN: bounds missing; got %v", values)
	}
}

func TestBuildFilterExpression_BEGINS_WITH(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:     core.FilterOpRegex,
			Field:  "name",
			Values: []core.FilterValue{core.NewStringFilterValue("^pref")},
		},
	})
	if err != nil {
		t.Fatalf("BEGINS_WITH: unexpected error %v", err)
	}
	if !strings.Contains(expr, "begins_with(") {
		t.Fatalf("BEGINS_WITH: expr=%q missing begins_with(", expr)
	}
}

func TestBuildFilterExpression_CONTAINS(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:     core.FilterOpRegex,
			Field:  "name",
			Values: []core.FilterValue{core.NewStringFilterValue("sub")},
		},
	})
	if err != nil {
		t.Fatalf("CONTAINS: unexpected error %v", err)
	}
	if !strings.Contains(expr, "contains(") {
		t.Fatalf("CONTAINS: expr=%q missing contains(", expr)
	}
}

func TestBuildFilterExpression_IS_NULL(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:     core.FilterOpExists,
			Field:  "deleted_at",
			Values: []core.FilterValue{core.NewBoolFilterValue(false)},
		},
	})
	if err != nil {
		t.Fatalf("IS_NULL: unexpected error %v", err)
	}
	if !strings.Contains(expr, "attribute_not_exists(") {
		t.Fatalf("IS_NULL: expr=%q missing attribute_not_exists(", expr)
	}
}

func TestBuildFilterExpression_EXISTS(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op:     core.FilterOpExists,
			Field:  "email",
			Values: []core.FilterValue{core.NewBoolFilterValue(true)},
		},
	})
	if err != nil {
		t.Fatalf("EXISTS: unexpected error %v", err)
	}
	if !strings.Contains(expr, "attribute_exists(") {
		t.Fatalf("EXISTS: expr=%q missing attribute_exists(", expr)
	}
}

func TestBuildFilterExpression_AND(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op: core.FilterOpAnd,
			Children: []core.FilterNode{
				leafEq("a", core.NewInt64FilterValue(1)),
				leafEq("b", core.NewInt64FilterValue(2)),
			},
		},
	})
	if err != nil {
		t.Fatalf("AND: unexpected error %v", err)
	}
	if !strings.Contains(strings.ToUpper(expr), "AND") {
		t.Fatalf("AND: expr=%q missing AND", expr)
	}
}

func TestBuildFilterExpression_OR(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op: core.FilterOpOr,
			Children: []core.FilterNode{
				leafEq("a", core.NewInt64FilterValue(1)),
				leafEq("b", core.NewInt64FilterValue(2)),
			},
		},
	})
	if err != nil {
		t.Fatalf("OR: unexpected error %v", err)
	}
	if !strings.Contains(strings.ToUpper(expr), "OR") {
		t.Fatalf("OR: expr=%q missing OR", expr)
	}
}

func TestBuildFilterExpression_NOT(t *testing.T) {
	expr, _, _, err := dynamodb.BuildFilterExpression(core.FilterDoc{
		Root: core.FilterNode{
			Op: core.FilterOpNot,
			Children: []core.FilterNode{
				leafEq("a", core.NewInt64FilterValue(1)),
			},
		},
	})
	if err != nil {
		t.Fatalf("NOT: unexpected error %v", err)
	}
	if !strings.Contains(strings.ToUpper(expr), "NOT") {
		t.Fatalf("NOT: expr=%q missing NOT", expr)
	}
}

func TestBuildFilterExpression_UnsupportedOp_Rejects(t *testing.T) {
	filter := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpNotIn,
		Field:  "x",
		Values: []core.FilterValue{core.NewInt64FilterValue(1)},
	}}
	_, _, _, err := dynamodb.BuildFilterExpression(filter)
	assertInvalidQueryToken(t, err, "dynamodb_expr_filter_unsupported_op")
}

func TestBuildUpdate_SetAndRemove_Mixed(t *testing.T) {
	record := map[string]core.FilterValue{
		"name": core.NewStringFilterValue("alice"),
		"old":  core.NewNullFilterValue(),
	}
	expr, names, values, err := dynamodb.BuildUpdate(record)
	if err != nil {
		t.Fatalf("BuildUpdate mixed: unexpected error %v", err)
	}
	up := strings.ToUpper(expr)
	if !strings.Contains(up, "SET") || !strings.Contains(up, "REMOVE") {
		t.Fatalf("BuildUpdate mixed: expr=%q missing SET / REMOVE", expr)
	}
	setIdx := strings.Index(up, "SET")
	removeIdx := strings.Index(up, "REMOVE")
	if setIdx == -1 || removeIdx == -1 || removeIdx <= setIdx {
		t.Fatalf("BuildUpdate mixed: clause order wrong; expr=%q", expr)
	}
	between := expr[setIdx+3 : removeIdx]
	if strings.HasSuffix(strings.TrimSpace(between), ",") {
		t.Fatalf("BuildUpdate mixed: extra comma between SET and REMOVE groups; expr=%q", expr)
	}

	if !hasNameMapping(names, "name") || !hasNameMapping(names, "old") {
		t.Fatalf("BuildUpdate mixed: names missing; got %v", names)
	}
	if !hasValueMapping(values, attrS("alice")) {
		t.Fatalf("BuildUpdate mixed: alice missing from values; got %v", values)
	}
	if strings.Contains(expr, "alice") {
		t.Fatalf("BuildUpdate mixed: literal leaked; expr=%q", expr)
	}
}

func TestBuildUpdate_AllRemove(t *testing.T) {
	record := map[string]core.FilterValue{
		"a": core.NewNullFilterValue(),
		"b": core.NewNullFilterValue(),
	}
	expr, names, values, err := dynamodb.BuildUpdate(record)
	if err != nil {
		t.Fatalf("BuildUpdate AllRemove: unexpected error %v", err)
	}
	up := strings.ToUpper(expr)
	if !strings.Contains(up, "REMOVE") {
		t.Fatalf("BuildUpdate AllRemove: expr=%q missing REMOVE", expr)
	}
	if strings.Contains(up, "SET") {
		t.Fatalf("BuildUpdate AllRemove: expr=%q contains unwanted SET", expr)
	}
	if !strings.Contains(expr, ",") {
		t.Fatalf("BuildUpdate AllRemove: expected comma between attributes; expr=%q", expr)
	}
	if len(values) != 0 {
		t.Fatalf("BuildUpdate AllRemove: REMOVE should have no values; got %v", values)
	}
	if len(names) != 2 {
		t.Fatalf("BuildUpdate AllRemove: names count = %d, want 2; got %v", len(names), names)
	}
}

func TestBuildUpdate_AllSet(t *testing.T) {
	record := map[string]core.FilterValue{
		"name":  core.NewStringFilterValue("alice"),
		"score": core.NewInt64FilterValue(42),
	}
	expr, names, _, err := dynamodb.BuildUpdate(record)
	if err != nil {
		t.Fatalf("BuildUpdate AllSet: unexpected error %v", err)
	}
	up := strings.ToUpper(expr)
	if !strings.Contains(up, "SET") {
		t.Fatalf("BuildUpdate AllSet: expr=%q missing SET", expr)
	}
	if strings.Contains(up, "REMOVE") {
		t.Fatalf("BuildUpdate AllSet: expr=%q contains unwanted REMOVE", expr)
	}
	if len(names) != 2 {
		t.Fatalf("BuildUpdate AllSet: names count = %d, want 2; got %v", len(names), names)
	}
}

func TestBuildUpdate_Empty_Rejects(t *testing.T) {
	_, _, _, err := dynamodb.BuildUpdate(map[string]core.FilterValue{})
	assertInvalidQueryToken(t, err, "dynamodb_expr_update_empty_record")
}

func TestFilterValueToAttr_String(t *testing.T) {
	a, err := dynamodb.FilterValueToAttr(core.NewStringFilterValue("alice"))
	if err != nil {
		t.Fatalf("string: unexpected error %v", err)
	}
	if a.S == nil || *a.S != "alice" {
		t.Fatalf("string: got %v, want S=\"alice\"", a)
	}
}

func TestFilterValueToAttr_Int64(t *testing.T) {
	a, err := dynamodb.FilterValueToAttr(core.NewInt64FilterValue(42))
	if err != nil {
		t.Fatalf("int64: unexpected error %v", err)
	}
	if a.N == nil || *a.N != "42" {
		t.Fatalf("int64: got %v, want N=\"42\"", a)
	}
}

func TestFilterValueToAttr_Float64(t *testing.T) {
	a, err := dynamodb.FilterValueToAttr(core.NewFloat64FilterValue(1.5))
	if err != nil {
		t.Fatalf("float64: unexpected error %v", err)
	}
	if a.N == nil {
		t.Fatalf("float64: N nil; got %v", a)
	}
	if !strings.HasPrefix(*a.N, "1.5") {
		t.Fatalf("float64: got N=%q, want prefix \"1.5\"", *a.N)
	}
}

func TestFilterValueToAttr_Bool(t *testing.T) {
	a, err := dynamodb.FilterValueToAttr(core.NewBoolFilterValue(true))
	if err != nil {
		t.Fatalf("bool: unexpected error %v", err)
	}
	if a.BOOL == nil || *a.BOOL != true {
		t.Fatalf("bool: got %v, want BOOL=true", a)
	}
}

func TestFilterValueToAttr_Bytes(t *testing.T) {
	a, err := dynamodb.FilterValueToAttr(core.NewBytesFilterValue([]byte{0x01, 0x02}))
	if err != nil {
		t.Fatalf("bytes: unexpected error %v", err)
	}
	if len(a.B) != 2 || a.B[0] != 0x01 || a.B[1] != 0x02 {
		t.Fatalf("bytes: got %v, want B=[1,2]", a)
	}
}

func TestFilterValueToAttr_Null(t *testing.T) {
	a, err := dynamodb.FilterValueToAttr(core.NewNullFilterValue())
	if err != nil {
		t.Fatalf("null: unexpected error %v", err)
	}
	if a.NULL == nil || *a.NULL != true {
		t.Fatalf("null: got %v, want NULL=true", a)
	}
}

func TestFilterValueToAttr_Unspecified_Rejects(t *testing.T) {
	_, err := dynamodb.FilterValueToAttr(core.FilterValue{})
	assertInvalidQueryToken(t, err, "dynamodb_expr_value_unsupported_type")
}

func TestExprBuild_ValueNeverAppearsInExpression(t *testing.T) {
	const trials = 200

	injectionLiterals := []string{
		"alice",
		"O'Reilly",
		"\"quoted\"",
		"; DROP TABLE users; --",
		"' OR 1=1 --",
		"foo) AND (bar",
		"\\x00\\xFF",
		"#sneaky :placeholder",
		"begins_with(name, :x)",
		"attribute_exists(secret)",
	}

	rng := rand.New(rand.NewSource(1))

	for i := 0; i < trials; i++ {
		lit := injectionLiterals[rng.Intn(len(injectionLiterals))]
		field := "f" + strings.Repeat("x", rng.Intn(3)+1)

		var filter core.FilterDoc
		switch rng.Intn(5) {
		case 0:
			filter = core.FilterDoc{Root: leafEq(field, core.NewStringFilterValue(lit))}
		case 1:
			filter = core.FilterDoc{Root: core.FilterNode{
				Op:    core.FilterOpIn,
				Field: field,
				Values: []core.FilterValue{
					core.NewStringFilterValue(lit),
					core.NewStringFilterValue("other"),
				},
			}}
		case 2:
			filter = core.FilterDoc{Root: core.FilterNode{
				Op:    core.FilterOpBetween,
				Field: field,
				Values: []core.FilterValue{
					core.NewStringFilterValue(lit),
					core.NewStringFilterValue(lit + "z"),
				},
			}}
		case 3:
			filter = core.FilterDoc{Root: core.FilterNode{
				Op: core.FilterOpAnd,
				Children: []core.FilterNode{
					leafEq(field, core.NewStringFilterValue(lit)),
					{
						Op:     core.FilterOpNe,
						Field:  field + "_b",
						Values: []core.FilterValue{core.NewStringFilterValue(lit)},
					},
				},
			}}
		case 4:
			filter = core.FilterDoc{Root: core.FilterNode{
				Op: core.FilterOpNot,
				Children: []core.FilterNode{
					leafEq(field, core.NewStringFilterValue(lit)),
				},
			}}
		}

		expr, _, _, err := dynamodb.BuildFilterExpression(filter)
		if err != nil {
			continue
		}
		if strings.Contains(expr, lit) {
			t.Fatalf("trial %d: literal %q leaked into expression %q", i, lit, expr)
		}
	}
}

func leafEq(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  field,
		Values: []core.FilterValue{v},
	}
}

func attrS(s string) dynamodb.AttrValue {
	cp := s
	return dynamodb.AttrValue{S: &cp}
}
func attrN(n string) dynamodb.AttrValue {
	cp := n
	return dynamodb.AttrValue{N: &cp}
}

func unwrapS(a dynamodb.AttrValue) (string, bool) {
	if a.S == nil {
		return "", false
	}
	return *a.S, true
}
func unwrapN(a dynamodb.AttrValue) (string, bool) {
	if a.N == nil {
		return "", false
	}
	return *a.N, true
}

func hasNameMapping(names dynamodb.ExprNames, ident string) bool {
	for _, got := range names {
		if got == ident {
			return true
		}
	}
	return false
}

func hasValueMapping(values dynamodb.ExprValues, want dynamodb.AttrValue) bool {
	for _, got := range values {
		if attrEqual(got, want) {
			return true
		}
	}
	return false
}

func attrEqual(a, b dynamodb.AttrValue) bool {
	switch {
	case a.S != nil && b.S != nil:
		return *a.S == *b.S
	case a.N != nil && b.N != nil:
		return *a.N == *b.N
	case a.BOOL != nil && b.BOOL != nil:
		return *a.BOOL == *b.BOOL
	case a.NULL != nil && b.NULL != nil:
		return *a.NULL == *b.NULL
	case a.B != nil && b.B != nil:
		if len(a.B) != len(b.B) {
			return false
		}
		for i := range a.B {
			if a.B[i] != b.B[i] {
				return false
			}
		}
		return true
	}
	return false
}

func assertInvalidQueryToken(t *testing.T, err error, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T (%v)", err, err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
	if cerr.Message != wantToken {
		t.Fatalf("want token %q, got %q", wantToken, cerr.Message)
	}
}
