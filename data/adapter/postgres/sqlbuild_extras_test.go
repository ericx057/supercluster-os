package postgres

import (
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestSqlBuild_Operators_AllComparisons(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		node   core.FilterNode
		wantOp string
	}{
		{"ne", neNode("f", core.NewInt64FilterValue(1)), "<>"},
		{"lt", ltNode("f", core.NewInt64FilterValue(1)), "<"},
		{"le", leNode("f", core.NewInt64FilterValue(1)), "<="},
		{"gt", gtNode("f", core.NewInt64FilterValue(1)), ">"},
		{"ge", geNode("f", core.NewInt64FilterValue(1)), ">="},
		{"regex", regexNode("f", core.NewStringFilterValue("pat")), "~"},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			q := core.Query{
				Operation: core.OperationSelect, Target: "t",
				Filter: core.FilterDoc{Root: c.node},
			}
			sql, _, err := BuildSelectSQL(q)
			if err != nil {
				t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
			}
			if !strings.Contains(sql, c.wantOp) {
				t.Errorf("operator %q not found in SQL: %q", c.wantOp, sql)
			}
			assertNoLiterals(t, sql)
		})
	}
}

func TestSqlBuild_Exists_EmitsIsNotNull(t *testing.T) {
	t.Parallel()

	q := core.Query{
		Operation: core.OperationSelect, Target: "t",
		Filter: core.FilterDoc{Root: existsNode("email")},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}
	if !strings.Contains(sql, "IS NOT NULL") {
		t.Errorf("IS NOT NULL not found in SQL: %q", sql)
	}
	if len(args) != 0 {
		t.Errorf("exists should produce no args, got %d", len(args))
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_Between_TwoPlaceholders(t *testing.T) {
	t.Parallel()

	q := core.Query{
		Operation: core.OperationSelect, Target: "t",
		Filter: core.FilterDoc{Root: betweenNode("age",
			core.NewInt64FilterValue(18),
			core.NewInt64FilterValue(65),
		)},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}
	wantSQL := `SELECT * FROM "t" WHERE "age" BETWEEN $1 AND $2`
	if sql != wantSQL {
		t.Errorf("SQL mismatch\n got:  %q\n want: %q", sql, wantSQL)
	}
	if len(args) != 2 {
		t.Errorf("args len: got %d, want 2", len(args))
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_NoFilter_EmitsSelectStar(t *testing.T) {
	t.Parallel()

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "events",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		t.Fatalf("BuildSelectSQL: unexpected error: %v", err)
	}
	wantSQL := `SELECT * FROM "events"`
	if sql != wantSQL {
		t.Errorf("SQL mismatch\n got:  %q\n want: %q", sql, wantSQL)
	}
	if len(args) != 0 {
		t.Errorf("args should be empty, got %v", args)
	}
	assertNoLiterals(t, sql)
}

func TestSqlBuild_Update_RequiresConditions(t *testing.T) {
	t.Parallel()

	m := core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "users",
		Record: map[string]core.FilterValue{
			"email": core.NewStringFilterValue("x"),
		},
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for update without conditions, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestSqlBuild_Delete_RequiresConditions(t *testing.T) {
	t.Parallel()

	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "users",
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for delete without conditions, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestSqlBuild_Insert_RejectsInvalidTargetIdentifier(t *testing.T) {
	t.Parallel()

	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "users; DROP TABLE users",
		Record: map[string]core.FilterValue{
			"id": core.NewInt64FilterValue(1),
		},
	}
	_, _, err := BuildMutateSQL(m)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for injected target, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestSqlBuild_Upsert_EmitsValidConflictColumnList(t *testing.T) {
	t.Parallel()

	t.Run("single_eq_emits_column_list", func(t *testing.T) {
		t.Parallel()
		m := core.Mutation{
			Verb:   core.MutationVerbUpsert,
			Target: "users",
			Record: map[string]core.FilterValue{
				"id":    core.NewInt64FilterValue(7),
				"email": core.NewStringFilterValue("a@b"),
			},
			Conditions: core.FilterDoc{Root: eqNode("id", core.NewInt64FilterValue(7))},
		}
		sql, _, err := BuildMutateSQL(m)
		if err != nil {
			t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
		}
		if !strings.Contains(sql, `ON CONFLICT ("id") DO UPDATE`) {
			t.Errorf("want valid ON CONFLICT (\"id\") DO UPDATE, got: %q", sql)
		}

		if strings.Contains(sql, `ON CONFLICT ("id" = `) {
			t.Errorf("predicate leaked into conflict target: %q", sql)
		}
	})

	t.Run("and_of_eq_emits_multi_column_conflict", func(t *testing.T) {
		t.Parallel()
		m := core.Mutation{
			Verb:   core.MutationVerbUpsert,
			Target: "orders",
			Record: map[string]core.FilterValue{
				"tenant_id": core.NewStringFilterValue("t1"),
				"order_id":  core.NewInt64FilterValue(42),
				"amount":    core.NewInt64FilterValue(100),
			},
			Conditions: core.FilterDoc{Root: core.FilterNode{
				Op: core.FilterOpAnd,
				Children: []core.FilterNode{
					eqNode("tenant_id", core.NewStringFilterValue("t1")),
					eqNode("order_id", core.NewInt64FilterValue(42)),
				},
			}},
		}
		sql, _, err := BuildMutateSQL(m)
		if err != nil {
			t.Fatalf("BuildMutateSQL: unexpected error: %v", err)
		}
		if !strings.Contains(sql, `ON CONFLICT ("tenant_id","order_id")`) &&
			!strings.Contains(sql, `ON CONFLICT ("order_id","tenant_id")`) {
			t.Errorf("expected two-column conflict target, got: %q", sql)
		}
	})

	t.Run("non_eq_conditions_rejected", func(t *testing.T) {
		t.Parallel()
		m := core.Mutation{
			Verb:   core.MutationVerbUpsert,
			Target: "users",
			Record: map[string]core.FilterValue{
				"id":    core.NewInt64FilterValue(7),
				"email": core.NewStringFilterValue("a@b"),
			},
			Conditions: core.FilterDoc{Root: core.FilterNode{
				Op:     core.FilterOpGt,
				Field:  "id",
				Values: []core.FilterValue{core.NewInt64FilterValue(0)},
			}},
		}
		_, _, err := BuildMutateSQL(m)
		if err == nil {
			t.Fatal("expected INVALID_QUERY for non-Eq conflict target")
		}
		ce, ok := err.(*core.Error)
		if !ok {
			t.Fatalf("expected *core.Error, got %T", err)
		}
		if ce.Code != core.INVALID_QUERY {
			t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
		}
	})
}
