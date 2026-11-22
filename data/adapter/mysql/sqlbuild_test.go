package mysql

import (
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMySQL_BuildSelect_EmitsQuestionMarkPlaceholdersOnly(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "customer_id",
			Values: []core.FilterValue{core.NewInt64FilterValue(42)},
		}},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}

	if strings.Contains(sql, "42") {
		t.Fatalf("SQL leaks the value 42: %q", sql)
	}
	if got := strings.Count(sql, "?"); got != 1 {
		t.Fatalf("placeholder count = %d, want 1; sql=%q", got, sql)
	}
	if len(args) != 1 {
		t.Fatalf("args length = %d, want 1", len(args))
	}
	if args[0] != int64(42) {
		t.Fatalf("args[0] = %v, want 42", args[0])
	}
}

func TestMySQL_BuildSelect_BacktickQuoting(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target:     "orders",
		Projection: []string{"id", "customer_id"},
	}
	sql, _, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}
	if !strings.Contains(sql, "`orders`") {
		t.Errorf("table not backtick-quoted: %q", sql)
	}
	if !strings.Contains(sql, "`id`") || !strings.Contains(sql, "`customer_id`") {
		t.Errorf("columns not backtick-quoted: %q", sql)
	}
}

func TestMySQL_BuildSelect_RejectsUnsafeIdentifier(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		target string
	}{
		{"backtick", "orders`drop"},
		{"semicolon", "orders;DROP"},
		{"single_quote", "orders'or'1'='1"},
		{"double_dash_comment", "orders--comment"},
		{"space", "orders junk"},
		{"newline", "orders\nfoo"},
		{"tab", "orders\tfoo"},
		{"empty", ""},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := BuildSelectSQL(core.Query{Target: tc.target})
			if err == nil {
				t.Fatalf("expected INVALID_QUERY for target %q, got nil", tc.target)
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("want *core.Error, got %T", err)
			}
			if ce.Code != core.INVALID_QUERY {
				t.Fatalf("Code = %v, want INVALID_QUERY", ce.Code)
			}
		})
	}
}

func TestMySQL_BuildSelect_PlaceholderArgCountInvariant(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpAnd,
			Children: []core.FilterNode{
				{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("paid")}},
				{Op: core.FilterOpGe, Field: "amount", Values: []core.FilterValue{core.NewInt64FilterValue(100)}},
				{Op: core.FilterOpIn, Field: "region", Values: []core.FilterValue{
					core.NewStringFilterValue("us-east"),
					core.NewStringFilterValue("us-west"),
				}},
			},
		}},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if got := strings.Count(sql, "?"); got != len(args) {
		t.Fatalf("placeholder count %d != arg count %d; sql=%q", got, len(args), sql)
	}
}

func TestMySQL_BuildSelect_Between(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpBetween,
			Field: "amount",
			Values: []core.FilterValue{
				core.NewInt64FilterValue(10),
				core.NewInt64FilterValue(100),
			},
		}},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, " BETWEEN ") {
		t.Fatalf("missing BETWEEN keyword: %q", sql)
	}
	if got := strings.Count(sql, "?"); got != 2 {
		t.Fatalf("placeholder count = %d, want 2; sql=%q", got, sql)
	}
	if len(args) != 2 {
		t.Fatalf("args length = %d, want 2", len(args))
	}
}

func TestMySQL_BuildSelect_RegexUsesREGEXP(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpRegex,
			Field:  "name",
			Values: []core.FilterValue{core.NewStringFilterValue("^A")},
		}},
	}
	sql, _, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, " REGEXP ") {
		t.Fatalf("expected REGEXP operator, got %q", sql)
	}
}

func TestMySQL_BuildSelect_OrderByLimitOffset(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target:  "orders",
		OrderBy: []core.SortClause{{Field: "created_at", Direction: core.SortDesc}},
		Limit:   25,
		Offset:  50,
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, " ORDER BY `created_at` DESC") {
		t.Errorf("missing ORDER BY: %q", sql)
	}
	if !strings.Contains(sql, " LIMIT ?") {
		t.Errorf("missing LIMIT placeholder: %q", sql)
	}
	if !strings.Contains(sql, " OFFSET ?") {
		t.Errorf("missing OFFSET placeholder: %q", sql)
	}
	if len(args) != 2 {
		t.Fatalf("args length = %d, want 2", len(args))
	}
	if args[0] != int64(25) || args[1] != int64(50) {
		t.Errorf("args = %v, want [25 50]", args)
	}
}

func TestMySQL_BuildMutate_Insert(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "orders",
		Record: map[string]core.FilterValue{
			"id":     core.NewInt64FilterValue(1),
			"amount": core.NewInt64FilterValue(99),
		},
	}
	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: %v", err)
	}
	if !strings.HasPrefix(sql, "INSERT INTO `orders`") {
		t.Errorf("missing INSERT prefix: %q", sql)
	}
	if !strings.Contains(sql, "VALUES (?,?)") {
		t.Errorf("placeholders not bound: %q", sql)
	}
	if len(args) != 2 {
		t.Fatalf("args length = %d, want 2", len(args))
	}
}

func TestMySQL_BuildMutate_Update_RequiresConditions(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "orders",
		Record: map[string]core.FilterValue{"status": core.NewStringFilterValue("paid")},
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for Update without conditions")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMySQL_BuildMutate_Update_Happy(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "orders",
		Record: map[string]core.FilterValue{"status": core.NewStringFilterValue("paid")},
		Conditions: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "id",
			Values: []core.FilterValue{core.NewInt64FilterValue(7)},
		}},
	}
	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: %v", err)
	}
	if !strings.HasPrefix(sql, "UPDATE `orders` SET ") {
		t.Errorf("missing UPDATE prefix: %q", sql)
	}
	if !strings.Contains(sql, "`status` = ?") {
		t.Errorf("SET fragment missing: %q", sql)
	}
	if !strings.Contains(sql, " WHERE ") {
		t.Errorf("WHERE clause missing: %q", sql)
	}
	if got := strings.Count(sql, "?"); got != len(args) {
		t.Fatalf("placeholder/arg mismatch: %d vs %d (%q)", got, len(args), sql)
	}
}

func TestMySQL_BuildMutate_Upsert_OnDuplicateKey(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbUpsert,
		Target: "orders",
		Record: map[string]core.FilterValue{
			"id":     core.NewInt64FilterValue(1),
			"status": core.NewStringFilterValue("paid"),
		},
		Conditions: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "id",
			Values: []core.FilterValue{core.NewInt64FilterValue(1)},
		}},
	}
	sql, _, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: %v", err)
	}
	if !strings.HasPrefix(sql, "INSERT INTO `orders`") {
		t.Errorf("missing INSERT prefix: %q", sql)
	}
	if !strings.Contains(sql, " AS new ") {
		t.Errorf("missing new-row alias `AS new`: %q", sql)
	}
	if !strings.Contains(sql, " ON DUPLICATE KEY UPDATE ") {
		t.Errorf("missing ON DUPLICATE KEY UPDATE: %q", sql)
	}
	if !strings.Contains(sql, "`status` = new.`status`") {
		t.Errorf("missing alias-qualified assignment: %q", sql)
	}
	if strings.Contains(sql, "VALUES(") {
		t.Errorf("emitted deprecated VALUES() form: %q", sql)
	}
}

func TestMySQL_BuildMutate_Upsert_RejectsMissingConditions(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbUpsert,
		Target: "orders",
		Record: map[string]core.FilterValue{"id": core.NewInt64FilterValue(1)},
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for Upsert without conditions")
	}
}

func TestMySQL_BuildMutate_Upsert_RejectsNonEqConditions(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbUpsert,
		Target: "orders",
		Record: map[string]core.FilterValue{"id": core.NewInt64FilterValue(1)},
		Conditions: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpGt,
			Field:  "amount",
			Values: []core.FilterValue{core.NewInt64FilterValue(100)},
		}},
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for non-eq upsert conditions")
	}
}

func TestMySQL_BuildMutate_Delete_RequiresConditions(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "orders",
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for Delete without conditions")
	}
}

func TestMySQL_BuildMutate_Delete_Happy(t *testing.T) {
	t.Parallel()
	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "orders",
		Conditions: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "id",
			Values: []core.FilterValue{core.NewInt64FilterValue(7)},
		}},
	}
	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: %v", err)
	}
	if !strings.HasPrefix(sql, "DELETE FROM `orders`") {
		t.Errorf("missing DELETE prefix: %q", sql)
	}
	if !strings.Contains(sql, " WHERE ") {
		t.Errorf("missing WHERE: %q", sql)
	}
	if len(args) != 1 {
		t.Fatalf("args length = %d, want 1", len(args))
	}
}

func TestMySQL_BuildMutate_UnknownVerb(t *testing.T) {
	t.Parallel()
	_, _, err := BuildMutateSQL(core.Mutation{Verb: core.MutationVerbUnspecified, Target: "orders"})
	if err == nil {
		t.Fatal("expected INVALID_QUERY for unspecified verb")
	}
}

func TestMySQL_BuildSelect_InEmptyValuesRejected(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpIn,
			Field: "id",
		}},
	}
	_, _, err := BuildSelectSQL(q)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for empty IN list")
	}
}

func TestMySQL_BuildSelect_Exists(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpExists, Field: "email"}},
	}
	sql, _, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, "`email` IS NOT NULL") {
		t.Errorf("missing IS NOT NULL: %q", sql)
	}
}

func TestMySQL_BuildSelect_Not(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpNot,
			Children: []core.FilterNode{
				{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("draft")}},
			},
		}},
	}
	sql, _, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, "NOT (") {
		t.Errorf("missing NOT (...) wrapping: %q", sql)
	}
}

func TestMySQL_BuildSelect_Or(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpOr,
			Children: []core.FilterNode{
				{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("paid")}},
				{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("shipped")}},
			},
		}},
	}
	sql, _, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, " OR ") {
		t.Errorf("missing OR: %q", sql)
	}
}

func TestMySQL_BuildSelect_NotIn(t *testing.T) {
	t.Parallel()
	q := core.Query{
		Target: "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpNotIn,
			Field: "region",
			Values: []core.FilterValue{
				core.NewStringFilterValue("us-east"),
				core.NewStringFilterValue("us-west"),
			},
		}},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if !strings.Contains(sql, " NOT IN (?,?)") {
		t.Errorf("missing NOT IN: %q", sql)
	}
	if len(args) != 2 {
		t.Fatalf("args length = %d, want 2", len(args))
	}
}
