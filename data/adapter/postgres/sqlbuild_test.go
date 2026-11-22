package postgres

import (
	"regexp"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var noLiteralRE = regexp.MustCompile(`'`)

func assertNoLiterals(t *testing.T, sql string) {
	t.Helper()
	if noLiteralRE.MatchString(sql) {
		t.Errorf("SQL contains single-quoted literal: %q", sql)
	}
}

func eqNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{v}}
}

func neNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpNe, Field: field, Values: []core.FilterValue{v}}
}

func ltNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpLt, Field: field, Values: []core.FilterValue{v}}
}

func leNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpLe, Field: field, Values: []core.FilterValue{v}}
}

func gtNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpGt, Field: field, Values: []core.FilterValue{v}}
}

func geNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpGe, Field: field, Values: []core.FilterValue{v}}
}

func inNode(field string, vals ...core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpIn, Field: field, Values: vals}
}

func notInNode(field string, vals ...core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpNotIn, Field: field, Values: vals}
}

func andNode(children ...core.FilterNode) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpAnd, Children: children}
}

func orNode(children ...core.FilterNode) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpOr, Children: children}
}

func notNode(child core.FilterNode) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpNot, Children: []core.FilterNode{child}}
}

func existsNode(field string) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpExists, Field: field}
}

func betweenNode(field string, lo, hi core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpBetween, Field: field, Values: []core.FilterValue{lo, hi}}
}

func regexNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpRegex, Field: field, Values: []core.FilterValue{v}}
}

func TestSqlBuild_Select_EqEmitsPlaceholder(t *testing.T) {
	t.Parallel()

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "users",
		Projection: []string{"id", "email"},
		Filter: core.FilterDoc{
			Root: eqNode("id", core.NewInt64FilterValue(7)),
		},
	}

	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}

	wantSQL := `SELECT "id","email" FROM "users" WHERE "id" = $1`
	if sql != wantSQL {
		t.Errorf("SQL mismatch\n got:  %q\n want: %q", sql, wantSQL)
	}
	if len(args) != 1 {
		t.Fatalf("args len: got %d, want 1", len(args))
	}
	if args[0] != int64(7) {
		t.Errorf("args[0]: got %v (%T), want int64(7)", args[0], args[0])
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_Select_RejectsInjectedIdentifier(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		target string
		field  string
	}{
		{"semicolon_in_target", "users; DROP TABLE users--", "id"},
		{"double_dash_in_target", "users--comment", "id"},
		{"space_in_target", "users x", "id"},
		{"quote_in_target", `users"x`, "id"},
		{"semicolon_in_field", "users", "id; DROP TABLE"},
		{"double_dash_in_field", "users", "id--x"},
		{"space_in_field", "users", "id x"},
		{"quote_in_field", "users", `id"x`},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			q := core.Query{
				Operation: core.OperationSelect,
				Target:    c.target,
				Filter: core.FilterDoc{
					Root: eqNode(c.field, core.NewInt64FilterValue(1)),
				},
			}
			_, _, err := BuildSelectSQL(q)
			if err == nil {
				t.Fatalf("BuildSelectSQL: expected INVALID_QUERY error for %q/%q, got nil", c.target, c.field)
			}
			ce, ok := err.(*core.Error)
			if !ok {
				t.Fatalf("BuildSelectSQL: expected *core.Error, got %T", err)
			}
			if ce.Code != core.INVALID_QUERY {
				t.Errorf("BuildSelectSQL: code = %v, want INVALID_QUERY", ce.Code)
			}
		})
	}
}

func TestSqlBuild_Select_BinaryAndOr(t *testing.T) {
	t.Parallel()

	t.Run("and", func(t *testing.T) {
		t.Parallel()
		q := core.Query{
			Operation:  core.OperationSelect,
			Target:     "orders",
			Projection: []string{"id"},
			Filter: core.FilterDoc{
				Root: andNode(
					eqNode("status", core.NewStringFilterValue("open")),
					gtNode("amount", core.NewFloat64FilterValue(100.0)),
				),
			},
		}
		sql, args, err := BuildSelectSQL(q)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(sql, "AND") {
			t.Errorf("AND not found in SQL: %q", sql)
		}
		if len(args) != 2 {
			t.Errorf("args len: got %d, want 2", len(args))
		}
		assertNoLiterals(t, sql)
	})

	t.Run("or", func(t *testing.T) {
		t.Parallel()
		q := core.Query{
			Operation:  core.OperationSelect,
			Target:     "orders",
			Projection: []string{"id"},
			Filter: core.FilterDoc{
				Root: orNode(
					eqNode("status", core.NewStringFilterValue("open")),
					eqNode("status", core.NewStringFilterValue("pending")),
				),
			},
		}
		sql, args, err := BuildSelectSQL(q)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(sql, "OR") {
			t.Errorf("OR not found in SQL: %q", sql)
		}
		if len(args) != 2 {
			t.Errorf("args len: got %d, want 2", len(args))
		}
		assertNoLiterals(t, sql)
	})

	t.Run("not", func(t *testing.T) {
		t.Parallel()
		q := core.Query{
			Operation:  core.OperationSelect,
			Target:     "orders",
			Projection: []string{"id"},
			Filter: core.FilterDoc{
				Root: notNode(eqNode("status", core.NewStringFilterValue("closed"))),
			},
		}
		sql, args, err := BuildSelectSQL(q)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(sql, "NOT") {
			t.Errorf("NOT not found in SQL: %q", sql)
		}
		if len(args) != 1 {
			t.Errorf("args len: got %d, want 1", len(args))
		}
		assertNoLiterals(t, sql)
	})
}

func TestSqlBuild_Select_InNotIn(t *testing.T) {
	t.Parallel()

	t.Run("in", func(t *testing.T) {
		t.Parallel()
		q := core.Query{
			Operation:  core.OperationSelect,
			Target:     "users",
			Projection: []string{"id"},
			Filter: core.FilterDoc{
				Root: inNode("status",
					core.NewStringFilterValue("a"),
					core.NewStringFilterValue("b"),
					core.NewStringFilterValue("c"),
				),
			},
		}
		sql, args, err := BuildSelectSQL(q)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(sql, "IN ($1,$2,$3)") {
			t.Errorf("IN clause not found in SQL: %q", sql)
		}
		if len(args) != 3 {
			t.Errorf("args len: got %d, want 3", len(args))
		}
		assertNoLiterals(t, sql)
	})

	t.Run("not_in", func(t *testing.T) {
		t.Parallel()
		q := core.Query{
			Operation:  core.OperationSelect,
			Target:     "users",
			Projection: []string{"id"},
			Filter: core.FilterDoc{
				Root: notInNode("status",
					core.NewStringFilterValue("x"),
					core.NewStringFilterValue("y"),
				),
			},
		}
		sql, args, err := BuildSelectSQL(q)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(sql, "NOT IN ($1,$2)") {
			t.Errorf("NOT IN clause not found in SQL: %q", sql)
		}
		if len(args) != 2 {
			t.Errorf("args len: got %d, want 2", len(args))
		}
		assertNoLiterals(t, sql)
	})
}

func TestSqlBuild_Insert_OrderedColumns(t *testing.T) {
	t.Parallel()

	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "users",
		Record: map[string]core.FilterValue{
			"id":    core.NewInt64FilterValue(7),
			"email": core.NewStringFilterValue("a@b"),
		},
	}

	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
	}

	wantSQL := `INSERT INTO "users" ("email","id") VALUES ($1,$2)`
	if sql != wantSQL {
		t.Errorf("SQL mismatch\n got:  %q\n want: %q", sql, wantSQL)
	}
	if len(args) != 2 {
		t.Fatalf("args len: got %d, want 2", len(args))
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_Update_SetWithConditions(t *testing.T) {
	t.Parallel()

	m := core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "users",
		Record: map[string]core.FilterValue{
			"email": core.NewStringFilterValue("new@b"),
		},
		Conditions: core.FilterDoc{
			Root: eqNode("id", core.NewInt64FilterValue(7)),
		},
	}

	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
	}

	wantSQL := `UPDATE "users" SET "email" = $1 WHERE "id" = $2`
	if sql != wantSQL {
		t.Errorf("SQL mismatch\n got:  %q\n want: %q", sql, wantSQL)
	}
	if len(args) != 2 {
		t.Fatalf("args len: got %d, want 2", len(args))
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_Upsert_RequiresConditions(t *testing.T) {
	t.Parallel()

	t.Run("upsert_without_conditions_errors", func(t *testing.T) {
		t.Parallel()
		m := core.Mutation{
			Verb:   core.MutationVerbUpsert,
			Target: "users",
			Record: map[string]core.FilterValue{
				"id":    core.NewInt64FilterValue(7),
				"email": core.NewStringFilterValue("a@b"),
			},
		}
		_, _, err := BuildMutateSQL(m)
		if err == nil {
			t.Fatal("expected INVALID_QUERY error for upsert without conditions, got nil")
		}
		ce, ok := err.(*core.Error)
		if !ok {
			t.Fatalf("expected *core.Error, got %T", err)
		}
		if ce.Code != core.INVALID_QUERY {
			t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
		}
		if ce.Message != "upsert_missing_conditions" {
			t.Errorf("message = %q, want upsert_missing_conditions", ce.Message)
		}
	})

	t.Run("upsert_with_conditions_succeeds", func(t *testing.T) {
		t.Parallel()
		m := core.Mutation{
			Verb:   core.MutationVerbUpsert,
			Target: "users",
			Record: map[string]core.FilterValue{
				"id":    core.NewInt64FilterValue(7),
				"email": core.NewStringFilterValue("a@b"),
			},
			Conditions: core.FilterDoc{
				Root: eqNode("id", core.NewInt64FilterValue(7)),
			},
		}
		sql, args, err := BuildMutateSQL(m)
		if err != nil {
			t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
		}
		if !strings.Contains(sql, "ON CONFLICT") {
			t.Errorf("ON CONFLICT not in upsert SQL: %q", sql)
		}
		if len(args) == 0 {
			t.Error("args should not be empty")
		}
		assertNoLiterals(t, sql)
	})
}

func TestSqlBuild_Delete_WithConditions(t *testing.T) {
	t.Parallel()

	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "users",
		Conditions: core.FilterDoc{
			Root: eqNode("id", core.NewInt64FilterValue(7)),
		},
	}

	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
	}

	wantSQL := `DELETE FROM "users" WHERE "id" = $1`
	if sql != wantSQL {
		t.Errorf("SQL mismatch\n got:  %q\n want: %q", sql, wantSQL)
	}
	if len(args) != 1 {
		t.Fatalf("args len: got %d, want 1", len(args))
	}
	if args[0] != int64(7) {
		t.Errorf("args[0]: got %v, want int64(7)", args[0])
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_Projection_QuotesIdentifiers(t *testing.T) {
	t.Parallel()

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "events",
		Projection: []string{"user_id", "created_at"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}

	if !strings.Contains(sql, `"user_id"`) {
		t.Errorf("projection identifier not double-quoted: %q", sql)
	}
	if !strings.Contains(sql, `"created_at"`) {
		t.Errorf("projection identifier not double-quoted: %q", sql)
	}
	if len(args) != 0 {
		t.Errorf("args len: got %d, want 0", len(args))
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_AllValuesAreBound(t *testing.T) {
	t.Parallel()

	selectCases := []struct {
		name string
		q    core.Query
	}{
		{
			"eq",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: eqNode("f", core.NewStringFilterValue("val"))},
			},
		},
		{
			"ne",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: neNode("f", core.NewInt64FilterValue(42))},
			},
		},
		{
			"lt",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: ltNode("f", core.NewFloat64FilterValue(3.14))},
			},
		},
		{
			"le",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: leNode("f", core.NewInt64FilterValue(10))},
			},
		},
		{
			"gt",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: gtNode("f", core.NewInt64FilterValue(5))},
			},
		},
		{
			"ge",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: geNode("f", core.NewInt64FilterValue(5))},
			},
		},
		{
			"in",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: inNode("f",
					core.NewStringFilterValue("x"),
					core.NewStringFilterValue("y"),
				)},
			},
		},
		{
			"not_in",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: notInNode("f",
					core.NewStringFilterValue("x"),
				)},
			},
		},
		{
			"and",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: andNode(
					eqNode("a", core.NewInt64FilterValue(1)),
					eqNode("b", core.NewInt64FilterValue(2)),
				)},
			},
		},
		{
			"or",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: orNode(
					eqNode("a", core.NewInt64FilterValue(1)),
					eqNode("b", core.NewInt64FilterValue(2)),
				)},
			},
		},
		{
			"not",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: notNode(eqNode("f", core.NewStringFilterValue("v")))},
			},
		},
		{
			"exists",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: existsNode("f")},
			},
		},
		{
			"between",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: betweenNode("age",
					core.NewInt64FilterValue(18),
					core.NewInt64FilterValue(65),
				)},
			},
		},
		{
			"regex",
			core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: regexNode("name", core.NewStringFilterValue("^foo"))},
			},
		},
	}

	for _, c := range selectCases {
		c := c
		t.Run("select/"+c.name, func(t *testing.T) {
			t.Parallel()
			sql, _, err := BuildSelectSQL(c.q)
			if err != nil {
				t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
			}
			assertNoLiterals(t, sql)
		})
	}

	mutateCases := []struct {
		name string
		m    core.Mutation
	}{
		{
			"insert",
			core.Mutation{
				Verb: core.MutationVerbInsert, Target: "t",
				Record: map[string]core.FilterValue{
					"col": core.NewStringFilterValue("value"),
				},
			},
		},
		{
			"update",
			core.Mutation{
				Verb: core.MutationVerbUpdate, Target: "t",
				Record: map[string]core.FilterValue{
					"col": core.NewStringFilterValue("new"),
				},
				Conditions: core.FilterDoc{Root: eqNode("id", core.NewInt64FilterValue(1))},
			},
		},
		{
			"delete",
			core.Mutation{
				Verb: core.MutationVerbDelete, Target: "t",
				Conditions: core.FilterDoc{Root: eqNode("id", core.NewInt64FilterValue(1))},
			},
		},
	}

	for _, c := range mutateCases {
		c := c
		t.Run("mutate/"+c.name, func(t *testing.T) {
			t.Parallel()
			sql, _, err := BuildMutateSQL(c.m)
			if err != nil {
				t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
			}
			assertNoLiterals(t, sql)
		})
	}
}

func TestSqlBuild_Select_RejectsInjectedProjection(t *testing.T) {
	t.Parallel()
	cases := []string{
		`id"; DROP TABLE users; --`,
		`id--x`,
		`id; SELECT pg_sleep(5)`,
		`id with space`,
		`id'union`,
	}
	for _, col := range cases {
		col := col
		t.Run(col, func(t *testing.T) {
			t.Parallel()
			q := core.Query{Target: "users", Projection: []string{"safe", col}}
			_, _, err := BuildSelectSQL(q)
			if err == nil {
				t.Fatalf("BuildSelectSQL accepted injected projection %q", col)
			}
			ce, ok := err.(*core.Error)
			if !ok || ce.Code != core.INVALID_QUERY {
				t.Fatalf("err = %v, want INVALID_QUERY *core.Error", err)
			}
			if ce.Message != "invalid_identifier" {
				t.Errorf("Message = %q, want invalid_identifier", ce.Message)
			}
		})
	}
}

func TestSqlBuild_Select_RejectsInjectedOrderBy(t *testing.T) {
	t.Parallel()
	cases := []string{
		`id"; DROP TABLE users; --`,
		`id--x`,
		`id; DELETE FROM t`,
	}
	for _, field := range cases {
		field := field
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			q := core.Query{
				Target:  "users",
				OrderBy: []core.SortClause{{Field: field, Direction: core.SortAsc}},
			}
			_, _, err := BuildSelectSQL(q)
			if err == nil {
				t.Fatalf("BuildSelectSQL accepted injected ORDER BY %q", field)
			}
			ce, ok := err.(*core.Error)
			if !ok || ce.Code != core.INVALID_QUERY {
				t.Fatalf("err = %v, want INVALID_QUERY *core.Error", err)
			}
		})
	}
}

func TestSqlBuild_Mutate_RejectsInjectedRecordColumn(t *testing.T) {
	t.Parallel()
	bad := `id"; DROP TABLE users; --`
	rec := map[string]core.FilterValue{
		"safe": core.NewInt64FilterValue(1),
		bad:    core.NewInt64FilterValue(2),
	}
	cases := []struct {
		name string
		m    core.Mutation
	}{
		{"insert", core.Mutation{Verb: core.MutationVerbInsert, Target: "t", Record: rec}},
		{"update", core.Mutation{Verb: core.MutationVerbUpdate, Target: "t", Record: rec,
			Conditions: core.FilterDoc{Root: eqNode("id", core.NewInt64FilterValue(1))}}},
		{"upsert", core.Mutation{Verb: core.MutationVerbUpsert, Target: "t", Record: rec,
			Conditions: core.FilterDoc{Root: eqNode("id", core.NewInt64FilterValue(1))}}},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := BuildMutateSQL(c.m)
			if err == nil {
				t.Fatalf("BuildMutateSQL accepted injected record column for %s", c.name)
			}
			ce, ok := err.(*core.Error)
			if !ok || ce.Code != core.INVALID_QUERY {
				t.Fatalf("err = %v, want INVALID_QUERY *core.Error", err)
			}
		})
	}
}
