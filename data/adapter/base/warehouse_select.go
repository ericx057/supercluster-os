package base

import (
	"regexp"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Values always bind as positional `?`, which BigQuery and Snowflake both accept.
type WarehouseDialect struct {
	Quote byte // identifier quote character
	// UpperUnquoted upper-cases plain identifier parts so they resolve like unquoted SQL (Snowflake).
	UpperUnquoted bool
	Regex         func(field string) string // regex predicate over a quoted field, one `?`
}

// BuildWarehouseSelect never interpolates values; identifiers are validated then quoted.
func BuildWarehouseSelect(q core.Query, d WarehouseDialect) (string, []any, error) {
	target, err := d.ident(q.Target)
	if err != nil {
		return "", nil, err
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	if len(q.Projection) == 0 {
		b.WriteString("*")
	}
	for i, col := range q.Projection {
		c, err := d.ident(col)
		if err != nil {
			return "", nil, err
		}
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(c)
	}
	b.WriteString(" FROM " + target)
	clause, args, err := d.node(q.Filter.Root)
	if err != nil {
		return "", nil, err
	}
	if clause != "" {
		b.WriteString(" WHERE " + clause)
	}
	for i, s := range q.OrderBy {
		f, err := d.ident(s.Field)
		if err != nil {
			return "", nil, err
		}
		if i == 0 {
			b.WriteString(" ORDER BY ")
		} else {
			b.WriteString(", ")
		}
		b.WriteString(f)
		if s.Direction == core.SortDesc {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
	}
	if q.Limit > 0 {
		b.WriteString(" LIMIT ?")
		args = append(args, int64(q.Limit))
	}
	if q.Offset > 0 {
		b.WriteString(" OFFSET ?")
		args = append(args, int64(q.Offset))
	}
	return b.String(), args, nil
}

func (d WarehouseDialect) ident(name string) (string, error) {
	if name == "" {
		return "", core.New(core.INVALID_QUERY, "empty_identifier")
	}
	if strings.ContainsAny(name, "`\"'\\;") || strings.Contains(name, "--") || strings.Contains(name, "/*") {
		return "", core.New(core.INVALID_QUERY, "invalid_identifier")
	}
	for _, r := range name {
		if r <= ' ' || r == 0x7f {
			return "", core.New(core.INVALID_QUERY, "invalid_identifier")
		}
	}
	q := string(d.Quote)
	parts := strings.Split(name, ".")
	for i, p := range parts {
		if p == "" {
			return "", core.New(core.INVALID_QUERY, "invalid_identifier")
		}
		if d.UpperUnquoted && simpleIdent.MatchString(p) {
			p = strings.ToUpper(p)
		}
		parts[i] = q + p + q
	}
	return strings.Join(parts, "."), nil
}

var simpleIdent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`)

var warehouseCmpOps = map[core.FilterOp]string{
	core.FilterOpEq: "=", core.FilterOpNe: "<>", core.FilterOpLt: "<",
	core.FilterOpLe: "<=", core.FilterOpGt: ">", core.FilterOpGe: ">=",
}

func (d WarehouseDialect) node(n core.FilterNode) (string, []any, error) {
	switch n.Op {
	case core.FilterOpUnspecified:
		return "", nil, nil
	case core.FilterOpAnd, core.FilterOpOr:
		return d.junction(n)
	case core.FilterOpNot:
		if len(n.Children) == 0 {
			return "", nil, core.New(core.INVALID_QUERY, "not_missing_child")
		}
		clause, args, err := d.node(n.Children[0])
		if err != nil {
			return "", nil, err
		}
		if clause == "" {
			return "", nil, core.New(core.INVALID_QUERY, "not_empty_child")
		}
		return "NOT (" + clause + ")", args, nil
	}
	f, err := d.ident(n.Field)
	if err != nil {
		return "", nil, err
	}
	vals := make([]any, len(n.Values))
	for i, v := range n.Values {
		vals[i], _ = core.UnwrapPlaintext(v)
	}
	switch n.Op {
	case core.FilterOpExists:
		return f + " IS NOT NULL", nil, nil
	case core.FilterOpIn, core.FilterOpNotIn:
		if len(vals) == 0 {
			return "", nil, core.New(core.INVALID_QUERY, "in_missing_values")
		}
		op := " IN ("
		if n.Op == core.FilterOpNotIn {
			op = " NOT IN ("
		}
		return f + op + strings.TrimSuffix(strings.Repeat("?,", len(vals)), ",") + ")", vals, nil
	case core.FilterOpBetween:
		if len(vals) < 2 {
			return "", nil, core.New(core.INVALID_QUERY, "between_needs_two_values")
		}
		return f + " BETWEEN ? AND ?", vals[:2], nil
	}
	if len(vals) == 0 {
		return "", nil, core.New(core.INVALID_QUERY, "comparison_missing_value")
	}
	if n.Op == core.FilterOpRegex {
		if d.Regex == nil {
			return "", nil, core.New(core.FEATURE_DISABLED, "regex_not_supported")
		}
		return d.Regex(f), vals[:1], nil
	}
	op, ok := warehouseCmpOps[n.Op]
	if !ok {
		return "", nil, core.New(core.INVALID_QUERY, "unknown_filter_op")
	}
	return f + " " + op + " ?", vals[:1], nil
}

func (d WarehouseDialect) junction(n core.FilterNode) (string, []any, error) {
	op := " AND "
	if n.Op == core.FilterOpOr {
		op = " OR "
	}
	var parts []string
	var args []any
	for _, c := range n.Children {
		clause, cargs, err := d.node(c)
		if err != nil {
			return "", nil, err
		}
		if clause != "" {
			parts = append(parts, "("+clause+")")
			args = append(args, cargs...)
		}
	}
	return strings.Join(parts, op), args, nil
}

func WithRowFilter(q core.Query, rf core.FilterDoc) core.Query {
	switch {
	case rf.Root.Op == core.FilterOpUnspecified:
	case q.Filter.Root.Op == core.FilterOpUnspecified:
		q.Filter = rf
	default:
		q.Filter = core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{q.Filter.Root, rf.Root}}}
	}
	return q
}
