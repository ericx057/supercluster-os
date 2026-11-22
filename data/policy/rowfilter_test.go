package policy

import (
	"testing"

	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestCompileRowFilter_ShippedTenantIsolationPolicy(t *testing.T) {
	doc, err := CompileRowFilter("row['tenant_id'] == caller.tenant_id",
		Caller{TenantID: "acme"})
	if err != nil {
		t.Fatalf("CompileRowFilter: %v", err)
	}
	if doc.Root.Op != core.FilterOpEq {
		t.Fatalf("Op = %v, want FilterOpEq", doc.Root.Op)
	}
	if doc.Root.Field != "tenant_id" {
		t.Fatalf("Field = %q, want tenant_id", doc.Root.Field)
	}
	if len(doc.Root.Values) != 1 {
		t.Fatalf("Values = %v, want 1 element", doc.Root.Values)
	}
	got, ok := core.UnwrapPlaintext(doc.Root.Values[0])
	if !ok {
		t.Fatalf("UnwrapPlaintext ok = false, want true")
	}
	if got != "acme" {
		t.Fatalf("Values[0] = %v, want %q (caller attr must bind)", got, "acme")
	}
}

func TestCompileRowFilter_AndJoin(t *testing.T) {
	doc, err := CompileRowFilter("row['tenant_id'] == caller.tenant_id && row['region'] == 'eu'",
		Caller{TenantID: "acme"})
	if err != nil {
		t.Fatalf("CompileRowFilter: %v", err)
	}
	if doc.Root.Op != core.FilterOpAnd {
		t.Fatalf("Op = %v, want FilterOpAnd", doc.Root.Op)
	}
	if len(doc.Root.Children) != 2 {
		t.Fatalf("Children = %d, want 2", len(doc.Root.Children))
	}
}

func TestCompileRowFilter_RejectsOutsideSubset(t *testing.T) {
	for _, expr := range []string{
		"1 == 1",
		"row['a'].startsWith('x')",
		"size(row) > 0",
		"row['a'] == row['b']",
		"has(row.a)",
		"caller.tenant_id == 'acme'",
		"row['tenant_id'] == caller.unknown_attr",
	} {
		if _, err := CompileRowFilter(expr, Caller{TenantID: "acme"}); err == nil {
			t.Fatalf("CompileRowFilter(%q) succeeded; must reject outside-subset expressions", expr)
		}
	}
}

func TestCompileRowFilter_ErrorNeverReturnsPassThroughDoc(t *testing.T) {
	doc, err := CompileRowFilter("size(row) > 0", Caller{TenantID: "acme"})
	if err == nil {
		t.Fatal("expected error")
	}
	if doc.Root.Op != core.FilterOpUnspecified {
		t.Fatal("error path returned a populated doc")
	}
}

func TestCompileRowFilter_InLeafMultipleValues(t *testing.T) {
	doc, err := CompileRowFilter("row['region'] in ['eu', 'us', 'apac']", Caller{TenantID: "acme"})
	if err != nil {
		t.Fatalf("CompileRowFilter: %v", err)
	}
	if doc.Root.Op != core.FilterOpIn {
		t.Fatalf("Op = %v, want FilterOpIn", doc.Root.Op)
	}
	if doc.Root.Field != "region" {
		t.Fatalf("Field = %q, want region", doc.Root.Field)
	}
	if len(doc.Root.Values) != 3 {
		t.Fatalf("Values = %v, want 3 elements", doc.Root.Values)
	}
	got, ok := core.UnwrapPlaintext(doc.Root.Values[1])
	if !ok || got != "us" {
		t.Fatalf("Values[1] = %v (ok=%v), want %q", got, ok, "us")
	}
}

func TestCompileRowFilter_OrJoin(t *testing.T) {
	doc, err := CompileRowFilter("row['region'] == 'eu' || row['region'] == 'us'", Caller{TenantID: "acme"})
	if err != nil {
		t.Fatalf("CompileRowFilter: %v", err)
	}
	if doc.Root.Op != core.FilterOpOr {
		t.Fatalf("Op = %v, want FilterOpOr", doc.Root.Op)
	}
	if len(doc.Root.Children) != 2 {
		t.Fatalf("Children = %d, want 2", len(doc.Root.Children))
	}
}

func TestCompileRowFilter_ComparisonOperators(t *testing.T) {
	for _, tt := range []struct {
		expr string
		op   core.FilterOp
	}{
		{"row['name'] != 'bob'", core.FilterOpNe},
		{"row['name'] < 'bob'", core.FilterOpLt},
		{"row['name'] <= 'bob'", core.FilterOpLe},
		{"row['name'] > 'bob'", core.FilterOpGt},
		{"row['name'] >= 'bob'", core.FilterOpGe},
	} {
		doc, err := CompileRowFilter(tt.expr, Caller{TenantID: "acme"})
		if err != nil {
			t.Fatalf("CompileRowFilter(%q): %v", tt.expr, err)
		}
		if doc.Root.Op != tt.op {
			t.Fatalf("CompileRowFilter(%q): Op = %v, want %v", tt.expr, doc.Root.Op, tt.op)
		}
	}
}

func TestCompileRowFilter_AllCallerAttrs(t *testing.T) {
	caller := Caller{TenantID: "acme", AgentID: "a1", Role: "reader", Region: "eu"}
	for _, tt := range []struct {
		expr string
		want string
	}{
		{"row['x'] == caller.tenant_id", "acme"},
		{"row['x'] == caller.agent_id", "a1"},
		{"row['x'] == caller.role", "reader"},
		{"row['x'] == caller.region", "eu"},
	} {
		doc, err := CompileRowFilter(tt.expr, caller)
		if err != nil {
			t.Fatalf("CompileRowFilter(%q): %v", tt.expr, err)
		}
		got, ok := core.UnwrapPlaintext(doc.Root.Values[0])
		if !ok || got != tt.want {
			t.Fatalf("CompileRowFilter(%q): Values[0] = %v (ok=%v), want %q", tt.expr, got, ok, tt.want)
		}
	}
}

func TestCompileRowFilter_CallerAttrRejectsNonEqOperator(t *testing.T) {
	if _, err := CompileRowFilter("row['tenant_id'] != caller.tenant_id", Caller{TenantID: "acme"}); err == nil {
		t.Fatal("CompileRowFilter succeeded; caller attr must reject non-== comparison")
	}
}

func TestRowFilterSubsetError(t *testing.T) {
	if err := RowFilterSubsetError("row['tenant_id'] == caller.tenant_id"); err != nil {
		t.Fatalf("RowFilterSubsetError: %v, want nil", err)
	}
	if err := RowFilterSubsetError("size(row) > 0"); err == nil {
		t.Fatal("RowFilterSubsetError: got nil, want error")
	}
}

func TestCompileRowFilter_LogicalErrorPropagation(t *testing.T) {
	for _, expr := range []string{
		"1 == 1 && row['a'] == 'x'",
		"row['a'] == 'x' && 1 == 1",
	} {
		if _, err := CompileRowFilter(expr, Caller{TenantID: "acme"}); err == nil {
			t.Fatalf("CompileRowFilter(%q) succeeded; want error to propagate from the invalid operand", expr)
		}
	}
}

func TestCompileRowFilter_InRejectsOutsideSubset(t *testing.T) {
	for _, expr := range []string{
		"caller.tenant_id in ['a', 'b']",
		"row['a'] in [row['b']]",
	} {
		if _, err := CompileRowFilter(expr, Caller{TenantID: "acme"}); err == nil {
			t.Fatalf("CompileRowFilter(%q) succeeded; must reject outside-subset in expressions", expr)
		}
	}
}

func TestCompileRowFilter_RowFieldRejectsOutsideSubset(t *testing.T) {
	for _, expr := range []string{
		"caller['tenant_id'] == 'acme'",
		"row[row['x']] == 'a'",
	} {
		if _, err := CompileRowFilter(expr, Caller{TenantID: "acme"}); err == nil {
			t.Fatalf("CompileRowFilter(%q) succeeded; must reject non-row['<col>'] left-hand sides", expr)
		}
	}
}

func TestCompileRowFilter_ComparisonRejectsNonCallerFieldSelection(t *testing.T) {
	if _, err := CompileRowFilter("row['a'] == op.verb", Caller{TenantID: "acme"}); err == nil {
		t.Fatal("CompileRowFilter succeeded; must reject non-caller field selection")
	}
}

func TestCompileRowFilter_RejectsUndeclaredReference(t *testing.T) {
	if _, err := CompileRowFilter("undeclared_var == 1", Caller{TenantID: "acme"}); err == nil {
		t.Fatal("CompileRowFilter succeeded; want CEL compile error for undeclared reference")
	}
}

func TestLiteralToFilterValue(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   ref.Val
		ok   bool
	}{
		{"string", types.String("x"), true},
		{"int64", types.Int(42), true},
		{"float64", types.Double(1.5), true},
		{"bool", types.Bool(true), true},
		{"unsupported", types.Bytes("x"), false},
	} {
		if _, err := literalToFilterValue(tt.in); (err == nil) != tt.ok {
			t.Fatalf("literalToFilterValue(%s): err = %v, want ok=%v", tt.name, err, tt.ok)
		}
	}
}

func TestExprKindName(t *testing.T) {
	for _, tt := range []struct {
		kind ast.ExprKind
		want string
	}{
		{ast.CallKind, "call"},
		{ast.ComprehensionKind, "comprehension/macro"},
		{ast.IdentKind, "identifier"},
		{ast.ListKind, "list"},
		{ast.LiteralKind, "literal"},
		{ast.MapKind, "map"},
		{ast.SelectKind, "field selection"},
		{ast.StructKind, "struct"},
		{ast.UnspecifiedExprKind, "unspecified"},
	} {
		if got := exprKindName(tt.kind); got != tt.want {
			t.Fatalf("exprKindName(%v) = %q, want %q", tt.kind, got, tt.want)
		}
	}
}
