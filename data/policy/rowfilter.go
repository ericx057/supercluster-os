package policy

import (
	"errors"
	"fmt"

	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/operators"
	"github.com/google/cel-go/common/types/ref"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var compareOps = map[string]core.FilterOp{
	operators.Equals:        core.FilterOpEq,
	operators.NotEquals:     core.FilterOpNe,
	operators.Less:          core.FilterOpLt,
	operators.LessEquals:    core.FilterOpLe,
	operators.Greater:       core.FilterOpGt,
	operators.GreaterEquals: core.FilterOpGe,
}

// CompileRowFilter binds caller.<attr> to literal values at compile time. On error
// the zero FilterDoc matches every row: callers must check err before using doc.
func CompileRowFilter(expr string, caller Caller) (core.FilterDoc, error) {
	celEnv, err := NewCELEnvironment()
	if err != nil {
		return core.FilterDoc{}, fmt.Errorf("row filter: build cel env: %w", err)
	}
	checked, issues := celEnv.env.Compile(expr)
	if issues != nil && issues.Err() != nil {
		return core.FilterDoc{}, &RowFilterError{Expr: expr, Reason: issues.Err()}
	}
	root, err := compileNode(checked.NativeRep().Expr(), caller)
	if err != nil {
		return core.FilterDoc{}, &RowFilterError{Expr: expr, Reason: err}
	}
	return core.FilterDoc{Root: root}, nil
}

// Error() omits the expression because it reaches agents; Detail() is operator-only.
type RowFilterError struct {
	Expr   string
	Reason error
}

func (e *RowFilterError) Error() string {
	return "row filter: expression is outside the supported subset"
}

// Detail is operator-facing only; never put it in a message an agent can read.
func (e *RowFilterError) Detail() string {
	return fmt.Sprintf("row filter: compile %q: %v", e.Expr, e.Reason)
}

func (e *RowFilterError) Unwrap() error { return e.Reason }

// RowFilterSubsetError returns the operator-facing Detail text. Subset membership
// depends only on expression shape, so a zero Caller suffices.
func RowFilterSubsetError(expr string) error {
	_, err := CompileRowFilter(expr, Caller{})
	var rfe *RowFilterError
	if errors.As(err, &rfe) {
		return errors.New(rfe.Detail())
	}
	return err
}

func compileNode(e ast.Expr, caller Caller) (core.FilterNode, error) {
	if e.Kind() != ast.CallKind {
		return core.FilterNode{}, fmt.Errorf("row filter: unsupported expression: %s", exprKindName(e.Kind()))
	}
	call := e.AsCall()
	fn := call.FunctionName()

	switch fn {
	case operators.LogicalAnd, operators.LogicalOr:
		args := call.Args()
		if len(args) != 2 {
			return core.FilterNode{}, fmt.Errorf("row filter: %s: want 2 operands, got %d", fn, len(args))
		}
		left, err := compileNode(args[0], caller)
		if err != nil {
			return core.FilterNode{}, err
		}
		right, err := compileNode(args[1], caller)
		if err != nil {
			return core.FilterNode{}, err
		}
		op := core.FilterOpAnd
		if fn == operators.LogicalOr {
			op = core.FilterOpOr
		}
		return core.FilterNode{Op: op, Children: []core.FilterNode{left, right}}, nil

	case operators.In:
		return compileIn(call)

	default:
		if op, ok := compareOps[fn]; ok {
			return compileComparison(call, op, caller)
		}
		return core.FilterNode{}, fmt.Errorf("row filter: unsupported function: %s", fn)
	}
}

func compileComparison(call ast.CallExpr, op core.FilterOp, caller Caller) (core.FilterNode, error) {
	args := call.Args()
	if len(args) != 2 {
		return core.FilterNode{}, fmt.Errorf("row filter: %s: want 2 operands, got %d", call.FunctionName(), len(args))
	}
	field, err := rowField(args[0])
	if err != nil {
		return core.FilterNode{}, err
	}
	value, err := compareValue(args[1], op, caller)
	if err != nil {
		return core.FilterNode{}, err
	}
	return core.FilterNode{Op: op, Field: field, Values: []core.FilterValue{value}}, nil
}

func compileIn(call ast.CallExpr) (core.FilterNode, error) {
	args := call.Args()
	if len(args) != 2 {
		return core.FilterNode{}, fmt.Errorf("row filter: in: want 2 operands, got %d", len(args))
	}
	field, err := rowField(args[0])
	if err != nil {
		return core.FilterNode{}, err
	}
	list := args[1]
	if list.Kind() != ast.ListKind {
		return core.FilterNode{}, fmt.Errorf("row filter: in: right-hand side must be a literal list, got %s", exprKindName(list.Kind()))
	}
	elems := list.AsList().Elements()
	values := make([]core.FilterValue, 0, len(elems))
	for _, el := range elems {
		if el.Kind() != ast.LiteralKind {
			return core.FilterNode{}, fmt.Errorf("row filter: in: list elements must be literals, got %s", exprKindName(el.Kind()))
		}
		v, err := literalToFilterValue(el.AsLiteral())
		if err != nil {
			return core.FilterNode{}, err
		}
		values = append(values, v)
	}
	return core.FilterNode{Op: core.FilterOpIn, Field: field, Values: values}, nil
}

func rowField(e ast.Expr) (string, error) {
	if e.Kind() != ast.CallKind {
		return "", fmt.Errorf("row filter: left-hand side must be row['<col>'], got %s", exprKindName(e.Kind()))
	}
	call := e.AsCall()
	if call.FunctionName() != operators.Index {
		return "", fmt.Errorf("row filter: left-hand side must be row['<col>'], got function %s", call.FunctionName())
	}
	args := call.Args()
	if len(args) != 2 {
		return "", fmt.Errorf("row filter: row[...] index: want 2 operands, got %d", len(args))
	}
	target, key := args[0], args[1]
	if target.Kind() != ast.IdentKind || target.AsIdent() != "row" {
		return "", fmt.Errorf("row filter: index target must be row, got %s", exprKindName(target.Kind()))
	}
	if key.Kind() != ast.LiteralKind {
		return "", fmt.Errorf("row filter: row[...] key must be a string literal, got %s", exprKindName(key.Kind()))
	}
	col, ok := key.AsLiteral().Value().(string)
	if !ok {
		return "", fmt.Errorf("row filter: row[...] key must be a string literal")
	}
	return col, nil
}

// Only FilterOpEq accepts a caller.<attr>, which binds to the caller's value.
func compareValue(e ast.Expr, op core.FilterOp, caller Caller) (core.FilterValue, error) {
	switch e.Kind() {
	case ast.LiteralKind:
		return literalToFilterValue(e.AsLiteral())

	case ast.SelectKind:
		sel := e.AsSelect()
		if sel.IsTestOnly() {
			return core.FilterValue{}, fmt.Errorf("row filter: unsupported macro in comparison right-hand side")
		}
		operand := sel.Operand()
		if operand.Kind() != ast.IdentKind || operand.AsIdent() != "caller" {
			return core.FilterValue{}, fmt.Errorf("row filter: unsupported field selection %q; only caller.<attr> is supported", sel.FieldName())
		}
		if op != core.FilterOpEq {
			return core.FilterValue{}, fmt.Errorf("row filter: caller.%s may only be compared with ==", sel.FieldName())
		}
		val, ok := callerAttr(caller, sel.FieldName())
		if !ok {
			return core.FilterValue{}, fmt.Errorf("row filter: unknown caller attribute %q", sel.FieldName())
		}
		return core.NewStringFilterValue(val), nil

	default:
		return core.FilterValue{}, fmt.Errorf("row filter: right-hand side must be a literal or caller.<attr>, got %s", exprKindName(e.Kind()))
	}
}

// Other Caller fields are deliberately out of scope for row scoping.
func callerAttr(caller Caller, attr string) (string, bool) {
	switch attr {
	case "tenant_id":
		return caller.TenantID, true
	case "agent_id":
		return caller.PolicyAgentID(), true
	case "role":
		return caller.Role, true
	case "region":
		return caller.Region, true
	default:
		return "", false
	}
}

// Other kinds are rejected rather than guessed at.
func literalToFilterValue(v ref.Val) (core.FilterValue, error) {
	switch val := v.Value().(type) {
	case string:
		return core.NewStringFilterValue(val), nil
	case int64:
		return core.NewInt64FilterValue(val), nil
	case float64:
		return core.NewFloat64FilterValue(val), nil
	case bool:
		return core.NewBoolFilterValue(val), nil
	default:
		return core.FilterValue{}, fmt.Errorf("row filter: unsupported literal type %T", val)
	}
}

func exprKindName(k ast.ExprKind) string {
	switch k {
	case ast.CallKind:
		return "call"
	case ast.ComprehensionKind:
		return "comprehension/macro"
	case ast.IdentKind:
		return "identifier"
	case ast.ListKind:
		return "list"
	case ast.LiteralKind:
		return "literal"
	case ast.MapKind:
		return "map"
	case ast.SelectKind:
		return "field selection"
	case ast.StructKind:
		return "struct"
	default:
		return "unspecified"
	}
}
