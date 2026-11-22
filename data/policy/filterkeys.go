package policy

import (
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// NonConjunctive prefixes an Operation.Filters value whose field sits only under OR or NOT,
// so it does not constrain every returned row and cannot satisfy filters_required.
const NonConjunctive = "!"

const filterPresentMarker = "<present>"

// ConjunctiveFields maps each leaf field under roots (an implicit AND) to whether any
// occurrence sits on an AND-only path from the root.
func ConjunctiveFields(roots ...core.FilterNode) map[string]bool {
	out := map[string]bool{}
	var walk func(n core.FilterNode, conj bool)
	walk = func(n core.FilterNode, conj bool) {
		if n.Field != "" {
			// Compilers ignore Field on logical and unspecified nodes, so only a leaf comparison counts.
			out[n.Field] = out[n.Field] || (conj && isLeafOp(n.Op))
		}
		conj = conj && n.Op == core.FilterOpAnd
		for _, c := range n.Children {
			walk(c, conj)
		}
	}
	for _, r := range roots {
		walk(r, true)
	}
	return out
}

// FilterKeys is the row-read/mutation Filters map: "<present>" for conjunctive fields,
// NonConjunctive+"<present>" otherwise; nil when there is no predicate.
func FilterKeys(root core.FilterNode) map[string]string {
	if root.Op == core.FilterOpUnspecified {
		return nil
	}
	fields := ConjunctiveFields(root)
	if len(fields) == 0 {
		return nil
	}
	out := make(map[string]string, len(fields))
	for f, conj := range fields {
		out[f] = filterPresentMarker
		if !conj {
			out[f] = NonConjunctive + filterPresentMarker
		}
	}
	return out
}

func isLeafOp(op core.FilterOp) bool {
	switch op {
	case core.FilterOpUnspecified, core.FilterOpAnd, core.FilterOpOr, core.FilterOpNot:
		return false
	}
	return true
}

func filterConstrains(v string) bool { return !strings.HasPrefix(v, NonConjunctive) }
