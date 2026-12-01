package postgres

import (
	"sort"
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Every value is bound as a $N placeholder and never formatted into the SQL text.
func BuildSelectSQL(q core.Query) (string, []any, error) {
	if err := validateIdentifier(q.Target); err != nil {
		return "", nil, err
	}

	var b strings.Builder
	var args []any

	b.WriteString("SELECT ")
	if len(q.Projection) == 0 {
		b.WriteString("*")
	} else {
		for i, col := range q.Projection {
			if i > 0 {
				b.WriteString(",")
			}
			if err := validateIdentifier(col); err != nil {
				return "", nil, err
			}
			b.WriteString(quoteIdent(col))
		}
	}

	b.WriteString(" FROM ")
	b.WriteString(quoteIdent(q.Target))

	if q.Filter.Root.Op != core.FilterOpUnspecified {
		counter := &argCounter{}
		clause, clauseArgs, err := compileNode(q.Filter.Root, counter)
		if err != nil {
			return "", nil, err
		}
		if clause != "" {
			b.WriteString(" WHERE ")
			b.WriteString(clause)
			args = append(args, clauseArgs...)
		}
	}

	if len(q.OrderBy) > 0 {
		b.WriteString(" ORDER BY ")
		for i, s := range q.OrderBy {
			if i > 0 {
				b.WriteString(", ")
			}
			if err := validateIdentifier(s.Field); err != nil {
				return "", nil, err
			}
			b.WriteString(quoteIdent(s.Field))
			if s.Direction == core.SortDesc {
				b.WriteString(" DESC")
			} else {
				b.WriteString(" ASC")
			}
		}
	}

	if q.Limit > 0 {
		counter := &argCounter{used: len(args)}
		b.WriteString(" LIMIT ")
		placeholder := counter.next()
		args = append(args, int64(q.Limit))
		b.WriteString(placeholder)
	}
	if q.Offset > 0 {
		counter := &argCounter{used: len(args)}
		b.WriteString(" OFFSET ")
		placeholder := counter.next()
		args = append(args, int64(q.Offset))
		b.WriteString(placeholder)
	}

	return b.String(), args, nil
}

func BuildMutateSQL(m core.Mutation) (string, []any, error) {
	if err := validateIdentifier(m.Target); err != nil {
		return "", nil, err
	}

	switch m.Verb {
	case core.MutationVerbInsert:
		return buildInsert(m)
	case core.MutationVerbUpdate:
		return buildUpdate(m)
	case core.MutationVerbUpsert:
		return buildUpsert(m)
	case core.MutationVerbDelete:
		return buildDelete(m)
	default:
		return "", nil, core.New(core.INVALID_QUERY, "unknown_mutation_verb")
	}
}

func buildInsert(m core.Mutation) (string, []any, error) {
	cols := sortedKeys(m.Record)
	counter := &argCounter{}

	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(quoteIdent(m.Target))
	b.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(",")
		}
		if err := validateIdentifier(c); err != nil {
			return "", nil, err
		}
		b.WriteString(quoteIdent(c))
	}
	b.WriteString(") VALUES (")

	args := make([]any, 0, len(cols))
	for i, c := range cols {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(counter.next())
		v, _ := core.UnwrapPlaintext(m.Record[c])
		args = append(args, v)
	}
	b.WriteString(")")

	return b.String(), args, nil
}

func buildUpdate(m core.Mutation) (string, []any, error) {
	if err := core.RequireMutationConditions(m); err != nil {
		return "", nil, err
	}

	cols := sortedKeys(m.Record)
	counter := &argCounter{}
	var args []any

	var b strings.Builder
	b.WriteString("UPDATE ")
	b.WriteString(quoteIdent(m.Target))
	b.WriteString(" SET ")

	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		if err := validateIdentifier(c); err != nil {
			return "", nil, err
		}
		b.WriteString(quoteIdent(c))
		b.WriteString(" = ")
		b.WriteString(counter.next())
		v, _ := core.UnwrapPlaintext(m.Record[c])
		args = append(args, v)
	}

	clause, clauseArgs, err := compileNode(m.Conditions.Root, counter)
	if err != nil {
		return "", nil, err
	}
	if clause == "" {
		return "", nil, core.New(core.INVALID_QUERY, "mutation_empty_conditions")
	}
	b.WriteString(" WHERE ")
	b.WriteString(clause)
	args = append(args, clauseArgs...)

	return b.String(), args, nil
}

func buildUpsert(m core.Mutation) (string, []any, error) {
	if err := core.RequireMutationConditions(m); err != nil {
		return "", nil, err
	}
	conflictCols, err := upsertConflictColumns(m.Conditions.Root)
	if err != nil {
		return "", nil, err
	}

	cols := sortedKeys(m.Record)
	counter := &argCounter{}

	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(quoteIdent(m.Target))
	b.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(",")
		}
		if err := validateIdentifier(c); err != nil {
			return "", nil, err
		}
		b.WriteString(quoteIdent(c))
	}
	b.WriteString(") VALUES (")

	args := make([]any, 0, len(cols))
	for i, c := range cols {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(counter.next())
		v, _ := core.UnwrapPlaintext(m.Record[c])
		args = append(args, v)
	}
	b.WriteString(")")

	b.WriteString(" ON CONFLICT (")
	for i, c := range conflictCols {
		if i > 0 {
			b.WriteString(",")
		}
		// Re-validated on purpose: quoteIdent must never see an unchecked string.
		if err := validateIdentifier(c); err != nil {
			return "", nil, err
		}
		b.WriteString(quoteIdent(c))
	}
	b.WriteString(") DO UPDATE SET ")

	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		if err := validateIdentifier(c); err != nil {
			return "", nil, err
		}
		b.WriteString(quoteIdent(c))
		b.WriteString(" = EXCLUDED.")
		b.WriteString(quoteIdent(c))
	}

	return b.String(), args, nil
}

// Only Eq or And-of-Eq, so no non-equality predicate can be smuggled into ON CONFLICT.
func upsertConflictColumns(n core.FilterNode) ([]string, error) {
	switch n.Op {
	case core.FilterOpEq:
		if n.Field == "" {
			return nil, core.New(core.INVALID_QUERY, "upsert_invalid_conflict")
		}
		if err := validateIdentifier(n.Field); err != nil {
			return nil, err
		}
		return []string{n.Field}, nil
	case core.FilterOpAnd:
		if len(n.Children) == 0 {
			return nil, core.New(core.INVALID_QUERY, "upsert_invalid_conflict")
		}
		cols := make([]string, 0, len(n.Children))
		for _, child := range n.Children {
			if child.Op != core.FilterOpEq || child.Field == "" {
				return nil, core.New(core.INVALID_QUERY, "upsert_invalid_conflict")
			}
			if err := validateIdentifier(child.Field); err != nil {
				return nil, err
			}
			cols = append(cols, child.Field)
		}
		return cols, nil
	default:
		return nil, core.New(core.INVALID_QUERY, "upsert_invalid_conflict")
	}
}

func buildDelete(m core.Mutation) (string, []any, error) {
	if err := core.RequireMutationConditions(m); err != nil {
		return "", nil, err
	}

	counter := &argCounter{}
	clause, args, err := compileNode(m.Conditions.Root, counter)
	if err != nil {
		return "", nil, err
	}
	if clause == "" {
		return "", nil, core.New(core.INVALID_QUERY, "mutation_empty_conditions")
	}

	var b strings.Builder
	b.WriteString("DELETE FROM ")
	b.WriteString(quoteIdent(m.Target))
	b.WriteString(" WHERE ")
	b.WriteString(clause)

	return b.String(), args, nil
}

type argCounter struct {
	used int
}

func (c *argCounter) next() string {
	c.used++
	return "$" + strconv.Itoa(c.used)
}

func compileNode(node core.FilterNode, counter *argCounter) (string, []any, error) {
	switch node.Op {
	case core.FilterOpUnspecified:
		return "", nil, nil

	case core.FilterOpEq, core.FilterOpNe, core.FilterOpLt,
		core.FilterOpLe, core.FilterOpGt, core.FilterOpGe:
		return compileComparison(node, counter)

	case core.FilterOpIn:
		return compileIn(node, counter, false)

	case core.FilterOpNotIn:
		return compileIn(node, counter, true)

	case core.FilterOpAnd:
		return compileJunction(node, counter, "AND")

	case core.FilterOpOr:
		return compileJunction(node, counter, "OR")

	case core.FilterOpNot:
		if len(node.Children) == 0 {
			return "", nil, core.New(core.INVALID_QUERY, "not_missing_child")
		}
		clause, args, err := compileNode(node.Children[0], counter)
		if err != nil {
			return "", nil, err
		}
		return "NOT (" + clause + ")", args, nil

	case core.FilterOpExists:
		if err := validateIdentifier(node.Field); err != nil {
			return "", nil, err
		}
		return quoteIdent(node.Field) + " IS NOT NULL", nil, nil

	case core.FilterOpBetween:
		return compileBetween(node, counter)

	case core.FilterOpRegex:
		return compileComparison(node, counter)

	default:
		return "", nil, core.New(core.INVALID_QUERY, "unknown_filter_op")
	}
}

func compileComparison(node core.FilterNode, counter *argCounter) (string, []any, error) {
	if err := validateIdentifier(node.Field); err != nil {
		return "", nil, err
	}
	if len(node.Values) == 0 {
		return "", nil, core.New(core.INVALID_QUERY, "comparison_missing_value")
	}

	op := comparisonOp(node.Op)
	ph := counter.next()
	v, _ := core.UnwrapPlaintext(node.Values[0])

	return quoteIdent(node.Field) + " " + op + " " + ph, []any{v}, nil
}

func comparisonOp(op core.FilterOp) string {
	switch op {
	case core.FilterOpEq:
		return "="
	case core.FilterOpNe:
		return "<>"
	case core.FilterOpLt:
		return "<"
	case core.FilterOpLe:
		return "<="
	case core.FilterOpGt:
		return ">"
	case core.FilterOpGe:
		return ">="
	case core.FilterOpRegex:
		return "~"
	default:
		return "="
	}
}

func compileIn(node core.FilterNode, counter *argCounter, negate bool) (string, []any, error) {
	if err := validateIdentifier(node.Field); err != nil {
		return "", nil, err
	}
	if len(node.Values) == 0 {
		return "", nil, core.New(core.INVALID_QUERY, "in_missing_values")
	}

	var b strings.Builder
	b.WriteString(quoteIdent(node.Field))
	if negate {
		b.WriteString(" NOT IN (")
	} else {
		b.WriteString(" IN (")
	}

	args := make([]any, 0, len(node.Values))
	for i, val := range node.Values {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(counter.next())
		v, _ := core.UnwrapPlaintext(val)
		args = append(args, v)
	}
	b.WriteString(")")

	return b.String(), args, nil
}

func compileJunction(node core.FilterNode, counter *argCounter, op string) (string, []any, error) {
	if len(node.Children) == 0 {
		return "", nil, nil
	}

	var parts []string
	var args []any
	for _, child := range node.Children {
		clause, childArgs, err := compileNode(child, counter)
		if err != nil {
			return "", nil, err
		}
		if clause != "" {
			parts = append(parts, "("+clause+")")
			args = append(args, childArgs...)
		}
	}
	if len(parts) == 0 {
		return "", nil, nil
	}
	return strings.Join(parts, " "+op+" "), args, nil
}

func compileBetween(node core.FilterNode, counter *argCounter) (string, []any, error) {
	if err := validateIdentifier(node.Field); err != nil {
		return "", nil, err
	}
	if len(node.Values) < 2 {
		return "", nil, core.New(core.INVALID_QUERY, "between_needs_two_values")
	}

	lo, _ := core.UnwrapPlaintext(node.Values[0])
	hi, _ := core.UnwrapPlaintext(node.Values[1])

	loPlaceholder := counter.next()
	hiPlaceholder := counter.next()

	sql := quoteIdent(node.Field) + " BETWEEN " + loPlaceholder + " AND " + hiPlaceholder
	return sql, []any{lo, hi}, nil
}

func validateIdentifier(name string) error {
	if name == "" {
		return core.New(core.INVALID_QUERY, "empty_identifier")
	}
	for _, r := range name {
		if r == '"' || r == ';' || r == '\'' {
			return core.New(core.INVALID_QUERY, "invalid_identifier")
		}
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' {
			return core.New(core.INVALID_QUERY, "invalid_identifier")
		}
	}

	if strings.Contains(name, "--") {
		return core.New(core.INVALID_QUERY, "invalid_identifier")
	}
	return nil
}

// Callers must validateIdentifier first; quoting alone is not the injection guard.
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func sortedKeys(m map[string]core.FilterValue) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
