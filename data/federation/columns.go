package federation

import (
	"slices"
	"strings"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

// resolveColumns refuses requested columns the caller cannot see (hidden or nonexistent alike)
// and expands an empty projection to the visible ones, so the gate sees what the read returns.
func resolveColumns(svc *policy.Service, caller policy.Caller, op policy.Operation, leg Leg) (Leg, policy.Operation, error) {
	probe := op
	probe.Columns = leg.Columns
	if len(leg.Columns) == 0 {
		probe.Columns = filterColumns(leg) // so an include scope withholds the filtered columns it omits
	}
	resolved, governed := allowDirectives(svc, caller, probe)
	if len(leg.Columns) == 0 {
		// No catalog columns: nothing to validate or expand.
		if governed && len(leg.Query.Projection) == 0 && readsColumns(resolved) {
			return leg, op, core.New(core.INVALID_QUERY, "projection_required")
		}
		// A caller filter on a withheld column is a value oracle even when the column is never returned.
		for _, c := range filterColumns(leg) {
			if governed && containsFold(resolved.ColumnExclude, c) {
				return leg, op, core.New(core.INVALID_QUERY, "unknown_column:"+c)
			}
		}
		return leg, op, nil
	}
	visible := leg.Columns
	if governed {
		visible = slices.DeleteFunc(slices.Clone(leg.Columns), func(c string) bool {
			return containsFold(resolved.ColumnExclude, c)
		})
		for _, c := range requestedColumns(leg) {
			if !containsFold(visible, c) {
				return leg, op, core.New(core.INVALID_QUERY, "unknown_column:"+c)
			}
		}
	}
	if len(leg.Query.Projection) == 0 {
		if len(visible) == 0 {
			visible = leg.Columns // all withheld: the engine refuses this as OUT_OF_SCOPE
		}
		leg.Query.Projection = slices.Clone(visible)
	}
	op.Columns = slices.Clone(leg.Query.Projection)
	return leg, op, nil
}

// allowDirectives is the caller's resolved allow set, governed=false when the gate denies
// regardless of columns, so validation cannot become an existence oracle on a denied read.
func allowDirectives(svc *policy.Service, caller policy.Caller, op policy.Operation) (policy.ResolvedAllow, bool) {
	resolved, ok, err := policy.ResolveActiveDirectives(svc, caller, op)
	if err != nil || !ok {
		return policy.ResolvedAllow{}, false
	}
	b := svc.ActiveBundle()
	if b == nil || b.Tenant != caller.TenantID {
		return policy.ResolvedAllow{}, false
	}
	if deny, _ := policy.MatchRules(b.Policy, caller.Role, op); len(deny) > 0 {
		return policy.ResolvedAllow{}, false
	}
	return resolved, true
}

func requestedColumns(leg Leg) []string {
	return slices.Concat(leg.Query.Projection, filterColumns(leg))
}

// filterColumns is every field the caller's own predicates name (not the policy's mandated row filter).
func filterColumns(leg Leg) []string {
	out := filterFields(leg.Query.Filter)
	for _, r := range leg.Residual {
		out = append(out, filterFields(core.FilterDoc{Root: r})...)
	}
	return out
}

func readsColumns(r policy.ResolvedAllow) bool {
	for _, expr := range slices.Concat(r.ApprovalRequired, r.ConstraintExprs) {
		if strings.Contains(expr, "columns") {
			return true
		}
	}
	return false
}

func containsFold(list []string, s string) bool {
	return slices.ContainsFunc(list, func(v string) bool { return result.SameColumn(v, s) })
}
