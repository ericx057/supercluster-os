package base_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var testDialect = base.WarehouseDialect{
	Quote: '`',
	Regex: func(field string) string { return "REGEXP_CONTAINS(" + field + ", ?)" },
}

func eqNode(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{v}}
}

func TestBuildWarehouseSelect(t *testing.T) {
	cases := []struct {
		name     string
		q        core.Query
		wantSQL  string
		wantArgs []any
	}{
		{
			name:    "bare target",
			q:       core.Query{Target: "accounts"},
			wantSQL: "SELECT * FROM `accounts`",
		},
		{
			name: "projection filter order limit",
			q: core.Query{
				Target:     "accounts",
				Projection: []string{"id", "name"},
				Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
					eqNode("tenant_id", core.NewStringFilterValue("acme")),
					{Op: core.FilterOpIn, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("a"), core.NewStringFilterValue("b")}},
					{Op: core.FilterOpNot, Children: []core.FilterNode{{Op: core.FilterOpExists, Field: "deleted_at"}}},
					{Op: core.FilterOpBetween, Field: "age", Values: []core.FilterValue{core.NewInt64FilterValue(1), core.NewInt64FilterValue(9)}},
					{Op: core.FilterOpRegex, Field: "email", Values: []core.FilterValue{core.NewStringFilterValue("@x$")}},
				}}},
				OrderBy: []core.SortClause{{Field: "id", Direction: core.SortDesc}},
				Limit:   10,
				Offset:  5,
			},
			wantSQL: "SELECT `id`,`name` FROM `accounts` WHERE (`tenant_id` = ?) AND (`status` IN (?,?)) AND " +
				"(NOT (`deleted_at` IS NOT NULL)) AND (`age` BETWEEN ? AND ?) AND (REGEXP_CONTAINS(`email`, ?)) " +
				"ORDER BY `id` DESC LIMIT ? OFFSET ?",
			wantArgs: []any{"acme", "a", "b", int64(1), int64(9), "@x$", int64(10), int64(5)},
		},
		{
			name: "or with not in",
			q: core.Query{Target: "t", Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpOr, Children: []core.FilterNode{
				{Op: core.FilterOpNotIn, Field: "a", Values: []core.FilterValue{core.NewInt64FilterValue(1)}},
				{Op: core.FilterOpGe, Field: "b", Values: []core.FilterValue{core.NewInt64FilterValue(2)}},
			}}}},
			wantSQL:  "SELECT * FROM `t` WHERE (`a` NOT IN (?)) OR (`b` >= ?)",
			wantArgs: []any{int64(1), int64(2)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql, args, err := base.BuildWarehouseSelect(tc.q, testDialect)
			if err != nil {
				t.Fatalf("BuildWarehouseSelect: %v", err)
			}
			if sql != tc.wantSQL {
				t.Errorf("sql =\n%s\nwant\n%s", sql, tc.wantSQL)
			}
			if !reflect.DeepEqual(args, tc.wantArgs) {
				t.Errorf("args = %#v, want %#v", args, tc.wantArgs)
			}
		})
	}
}

func TestBuildWarehouseSelectRejectsUnsafe(t *testing.T) {
	cases := map[string]core.Query{
		"empty target":        {},
		"quote in target":     {Target: "a`b"},
		"other quote":         {Target: `a"b`},
		"comment in column":   {Target: "t", Projection: []string{"a--b"}},
		"space in filter":     {Target: "t", Filter: core.FilterDoc{Root: eqNode("a b", core.NewInt64FilterValue(1))}},
		"semicolon in order":  {Target: "t", OrderBy: []core.SortClause{{Field: "a;"}}},
		"comparison no value": {Target: "t", Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "a"}}},
		"between one value": {Target: "t", Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpBetween, Field: "a", Values: []core.FilterValue{core.NewInt64FilterValue(1)}}}},
		"not of empty and": {Target: "t", Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpNot, Children: []core.FilterNode{{Op: core.FilterOpAnd}}}}},
		"unknown op": {Target: "t", Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOp(999), Field: "a"}}},
	}
	for name, q := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := base.BuildWarehouseSelect(q, testDialect)
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("err = %v, want INVALID_QUERY", err)
			}
		})
	}
}

var snowDialect = base.WarehouseDialect{
	Quote:         '"',
	UpperUnquoted: true,
	Regex:         func(field string) string { return "REGEXP_INSTR(" + field + ", ?) > 0" },
}

func TestBuildWarehouseSelectIdentifiers(t *testing.T) {
	cases := []struct {
		name    string
		d       base.WarehouseDialect
		q       core.Query
		wantSQL string
	}{
		{"snowflake bare lower", snowDialect, core.Query{Target: "orders"}, `SELECT * FROM "ORDERS"`},
		{"snowflake dotted", snowDialect, core.Query{Target: "DB.SCHEMA.T"}, `SELECT * FROM "DB"."SCHEMA"."T"`},
		{"snowflake mixed case upper-cased", snowDialect, core.Query{Target: "Db.sch.Orders", Projection: []string{"Id"}, OrderBy: []core.SortClause{{Field: "created_at"}}},
			`SELECT "ID" FROM "DB"."SCH"."ORDERS" ORDER BY "CREATED_AT" ASC`},
		{"snowflake non-simple part kept exact", snowDialect, core.Query{Target: "db.my-schema.t", Projection: []string{"1col"}},
			`SELECT "1col" FROM "DB"."my-schema"."T"`},
		{"snowflake filter", snowDialect, core.Query{Target: "t", Filter: core.FilterDoc{Root: eqNode("tenant", core.NewStringFilterValue("a"))}},
			`SELECT * FROM "T" WHERE "TENANT" = ?`},
		{"bigquery dotted", testDialect, core.Query{Target: "proj.ds.Orders"}, "SELECT * FROM `proj`.`ds`.`Orders`"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql, _, err := base.BuildWarehouseSelect(tc.q, tc.d)
			if err != nil {
				t.Fatalf("BuildWarehouseSelect: %v", err)
			}
			if sql != tc.wantSQL {
				t.Errorf("sql = %s, want %s", sql, tc.wantSQL)
			}
		})
	}
}

func TestBuildWarehouseSelectRejectsInjectionAndEmptyParts(t *testing.T) {
	for _, d := range []base.WarehouseDialect{testDialect, snowDialect} {
		for _, target := range []string{"a.b`; DROP TABLE x;--", `a."b`, "a..b", ".a", "a."} {
			_, _, err := base.BuildWarehouseSelect(core.Query{Target: target}, d)
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Errorf("target %q: err = %v, want INVALID_QUERY", target, err)
			}
		}
	}
}
