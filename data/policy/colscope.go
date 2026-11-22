package policy

import "strings"

func readsRows(v Verb) bool { return v == VerbRead || v == VerbAggregate }

func applyColumnScope(resolved ResolvedAllow, op Operation) ResolvedAllow {
	if !readsRows(op.Verb) || !resolved.ColumnIncludeScoped {
		return resolved
	}
	set := make(map[string]struct{}, len(resolved.ColumnExclude)+len(op.Columns))
	for _, c := range resolved.ColumnExclude {
		set[c] = struct{}{}
	}
	for _, c := range op.Columns {
		if !containsFold(resolved.ColumnInclude, c) {
			set[c] = struct{}{}
		}
	}
	out := resolved
	out.ColumnExclude = sortedSet(set)
	return out
}

// columnScopeRefused: an include scope or column rule with no projection cannot be
// judged, and a read of only withheld columns would still disclose the row count.
func columnScopeRefused(resolved ResolvedAllow, op Operation) bool {
	if !readsRows(op.Verb) {
		return false
	}
	if len(op.Columns) == 0 {
		return resolved.ColumnIncludeScoped ||
			mentionsColumns(resolved.ConstraintExprs) || mentionsColumns(resolved.ApprovalRequired)
	}
	for _, c := range op.Columns {
		if !containsFold(resolved.ColumnExclude, c) {
			return false
		}
	}
	return true
}

// An empty projection reads every column, so a rule over op.columns cannot be judged.
// Substring match over-refuses on any "columns" text; a CEL AST walk would be exact.
func mentionsColumns(exprs []string) bool {
	for _, e := range exprs {
		if strings.Contains(e, "columns") {
			return true
		}
	}
	return false
}

func containsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}
