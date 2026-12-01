package policy

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	specificityWildcard  = 1
	specificityPattern   = 2
	specificityWhitelist = 3
)

// Deny matches carry DenyRuleID and Reason with a zero Rule; allow matches carry
// Rule and an empty DenyRuleID.
type Match struct {
	Rule         OperationRule
	Agent        string
	Source       string
	Specificity  int // one of the specificity* constants
	DenyRuleID   RuleID
	Reason       DenyReason
	RoleLimits   *RateLimits
	RoleCostCaps *CostCaps
}

// Reason is ReasonTenantDeny or ReasonRoleDeny.
type DenyResolution struct {
	RuleID RuleID
	Reason DenyReason
	Source string
}

// ResolvedAllow accumulates restrictions across matches and never relaxes them.
type ResolvedAllow struct {
	PrimaryRuleID    RuleID
	AppliedRuleIDs   []RuleID
	RowFilter        core.FilterDoc
	ConstraintExprs  []string
	FiltersRequired  []string
	ColumnInclude    []string
	ColumnExclude    []string
	RedactResponse   []string
	RateLimits       *RateLimits
	CostCaps         *CostCaps
	ApprovalRequired []string
	AuditRequired    bool
	// GrantID is set only from a grant rule that actually matched.
	GrantID string
	// ColumnIncludeScoped is true when any matched rule set columns.include;
	// ColumnInclude alone cannot tell "no scope" from an empty intersection.
	ColumnIncludeScoped bool
	// BundleVersion is the version of the bundle this set was resolved
	// from; set by the engine so a mid-eval publish cannot relabel it.
	BundleVersion string
}

// patternFor returns nil for a pattern RE2 rejects.
func patternFor(rule OperationRule) *regexp.Regexp {
	if rule.TablesMatch == "" {
		return nil
	}
	rx, err := sharedRegexCache.Get(rule.TablesMatch)
	if err != nil {
		return nil
	}
	return rx
}

// Mixed selectors take the most specific one.
func scopeSpecificity(r OperationRule) int {
	switch {
	case len(r.Tables) >= 1:
		return specificityWhitelist
	case r.TablesMatch != "":
		return specificityPattern
	case r.Wildcard:
		return specificityWildcard
	default:
		return 0
	}
}

func ruleMatches(rule OperationRule, op Operation) bool {
	if op.Verb != rule.Verb {
		return false
	}
	if op.Schema != "" && rule.Schema != "" && op.Schema != rule.Schema {
		return false
	}
	inScope := false
	switch {
	case rule.Wildcard:
		inScope = true
	case len(rule.Tables) > 0:
		for _, t := range rule.Tables {
			if t == op.Table {
				inScope = true
				break
			}
		}
	}
	if !inScope && rule.TablesMatch != "" {
		if rx := patternFor(rule); rx != nil && rx.MatchString(op.Table) {
			inScope = true
		}
	}
	if !inScope {
		return false
	}
	for _, t := range rule.TablesExclude {
		if t == op.Table {
			return false
		}
	}
	return true
}

// MatchRules does not short-circuit; callers must select DENY when denyMatches is non-empty.
func MatchRules(p Policy, role string, op Operation) (denyMatches []Match, allowMatches []Match) {
	// Rank 1: tenant-level deny.
	if p.Defaults != nil {
		for _, d := range p.Defaults.Deny {
			if d.Source == op.Source {
				denyMatches = append(denyMatches, Match{
					Source:     op.Source,
					DenyRuleID: RuleID(fmt.Sprintf("deny_tenant_%s", d.Source)),
					Reason:     ReasonTenantDeny,
				})
			}
		}
	}

	// A roleless caller selects no agent: an agent keyed "" would match every caller
	// that forgot a role. Tenant denies above still apply.
	if strings.TrimSpace(role) == "" {
		return denyMatches, nil
	}

	ap, ok := p.Agents[role]
	if !ok {
		return denyMatches, allowMatches
	}

	// Rank 2: role-level deny.
	for _, d := range ap.Deny {
		if d.Source == op.Source {
			denyMatches = append(denyMatches, Match{
				Agent:      role,
				Source:     op.Source,
				DenyRuleID: RuleID(fmt.Sprintf("deny_role_%s_%s", role, d.Source)),
				Reason:     ReasonRoleDeny,
			})
		}
	}

	// Declaration order is preserved so specificity ties resolve first-wins.
	sp, ok := ap.Sources[op.Source]
	if !ok {
		return denyMatches, allowMatches
	}
	for _, r := range sp.Operations {
		if !ruleMatches(r, op) {
			continue
		}
		allowMatches = append(allowMatches, Match{
			Rule:         r,
			Agent:        role,
			Source:       op.Source,
			Specificity:  scopeSpecificity(r),
			RoleLimits:   ap.RateLimits,
			RoleCostCaps: ap.CostCaps,
		})
	}
	return denyMatches, allowMatches
}

// ResolveDeny: tenant denies beat role denies; within a level the first wins.
func ResolveDeny(denyMatches []Match) DenyResolution {
	var tenant, role *Match
	for i := range denyMatches {
		m := &denyMatches[i]
		switch m.Reason {
		case ReasonTenantDeny:
			if tenant == nil {
				tenant = m
			}
		case ReasonRoleDeny:
			if role == nil {
				role = m
			}
		}
	}
	if tenant != nil {
		return DenyResolution{RuleID: tenant.DenyRuleID, Reason: ReasonTenantDeny, Source: tenant.Source}
	}
	if role != nil {
		return DenyResolution{RuleID: role.DenyRuleID, Reason: ReasonRoleDeny, Source: role.Source}
	}
	// Empty input returns a zero resolution rather than panicking.
	return DenyResolution{}
}

// ResolveAllowSet fails the whole resolution on an uncompilable row_filter: a dropped
// filter is an unfiltered read. No matches returns a zero value; treat as out of scope.
func ResolveAllowSet(allowMatches []Match, caller Caller) (ResolvedAllow, error) {
	if len(allowMatches) == 0 {
		return ResolvedAllow{}, nil
	}

	out := ResolvedAllow{
		AppliedRuleIDs: make([]RuleID, 0, len(allowMatches)),
		GrantID:        grantIDFor(allowMatches),
	}

	bestIdx := 0
	bestSpec := allowMatches[0].Specificity

	var filterNodes []core.FilterNode
	var includeSet map[string]struct{} // nil until a rule scopes columns
	excludeSet := map[string]struct{}{}
	filtersSet := map[string]struct{}{}
	redactSet := map[string]struct{}{}
	approvalSet := map[string]struct{}{}

	for i, m := range allowMatches {
		r := m.Rule
		out.AppliedRuleIDs = append(out.AppliedRuleIDs, r.ID)

		if m.Specificity > bestSpec {
			bestSpec = m.Specificity
			bestIdx = i
		}

		if r.RowFilter != "" {
			doc, err := CompileRowFilter(r.RowFilter, caller)
			if err != nil {
				// No rule ID: this error reaches agents, and rule identifiers must not.
				return ResolvedAllow{}, fmt.Errorf("policy: resolve row_filter: %w", err)
			}
			filterNodes = append(filterNodes, doc.Root)
		}

		if r.Columns != nil {
			if len(r.Columns.Include) > 0 {
				includeSet = intersectInclude(includeSet, r.Columns.Include)
			}
			for _, c := range r.Columns.Exclude {
				excludeSet[c] = struct{}{}
			}
		}

		for _, f := range r.FiltersRequired {
			filtersSet[f] = struct{}{}
		}

		out.ConstraintExprs = append(out.ConstraintExprs, r.Constraints...)

		// redact_response is enforced as columns.exclude, so every read path drops it.
		for _, c := range r.RedactResponse {
			redactSet[c] = struct{}{}
			excludeSet[c] = struct{}{}
		}

		for _, a := range r.ApprovalRequired {
			approvalSet[a] = struct{}{}
		}

		if r.AuditRequired {
			out.AuditRequired = true
		}

		// Rate limits come only from the role level; the DSL has no per-rule limits.
		out.RateLimits = MergeRateLimitsMin(out.RateLimits, m.RoleLimits)

		out.CostCaps = MergeCostCapsMin(out.CostCaps, r.CostCaps)
		out.CostCaps = MergeCostCapsMin(out.CostCaps, m.RoleCostCaps)
	}

	out.PrimaryRuleID = allowMatches[bestIdx].Rule.ID
	out.RowFilter = joinFilterNodes(filterNodes)

	out.ColumnInclude = sortedSet(includeSet)
	out.ColumnIncludeScoped = includeSet != nil
	out.ColumnExclude = sortedSet(excludeSet)
	out.FiltersRequired = sortedSet(filtersSet)
	out.RedactResponse = sortedSet(redactSet)
	out.ApprovalRequired = sortedSet(approvalSet)

	return out, nil
}

// joinFilterNodes returns a lone node as root and N nodes as one N-ary AND; zero
// nodes is the match-all FilterDoc.
func joinFilterNodes(nodes []core.FilterNode) core.FilterDoc {
	switch len(nodes) {
	case 0:
		return core.FilterDoc{}
	case 1:
		return core.FilterDoc{Root: nodes[0]}
	default:
		return core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: nodes}}
	}
}

// Empty input yields nil, not an empty slice.
func sortedSet(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Zero is treated as unset. Returns a fresh pointer so callers cannot mutate inputs.
func MergeRateLimitsMin(a, b *RateLimits) *RateLimits {
	if a == nil && b == nil {
		return nil
	}
	if a == nil {
		cp := *b
		return &cp
	}
	if b == nil {
		cp := *a
		return &cp
	}
	out := *a
	out.ReadsPerMin = minNonZeroInt(out.ReadsPerMin, b.ReadsPerMin)
	out.WritesPerMin = minNonZeroInt(out.WritesPerMin, b.WritesPerMin)
	out.BytesPerMin = minNonZeroInt64(out.BytesPerMin, b.BytesPerMin)
	return &out
}

// Zero is treated as unset. Returns a fresh pointer when either side is non-nil.
func MergeCostCapsMin(a, b *CostCaps) *CostCaps {
	if a == nil && b == nil {
		return nil
	}
	if a == nil {
		cp := *b
		return &cp
	}
	if b == nil {
		cp := *a
		return &cp
	}
	out := *a
	out.BigQueryBytesPerDay = minNonZeroInt64(out.BigQueryBytesPerDay, b.BigQueryBytesPerDay)
	out.SnowflakeCreditsPerDay = minNonZeroFloat(out.SnowflakeCreditsPerDay, b.SnowflakeCreditsPerDay)
	return &out
}

func minNonZeroInt(a, b int) int {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	case a < b:
		return a
	default:
		return b
	}
}

func minNonZeroInt64(a, b int64) int64 {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	case a < b:
		return a
	default:
		return b
	}
}

func minNonZeroFloat(a, b float64) float64 {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	case a < b:
		return a
	default:
		return b
	}
}

// intersectInclude narrows the running include scope to cols; a nil scope
// means no rule has scoped columns yet, so cols becomes the scope.
func intersectInclude(scope map[string]struct{}, cols []string) map[string]struct{} {
	out := make(map[string]struct{}, len(cols))
	if scope == nil {
		for _, c := range cols {
			out[c] = struct{}{}
		}
		return out
	}
	lowerScope := make(map[string]struct{}, len(scope))
	for k := range scope {
		lowerScope[strings.ToLower(k)] = struct{}{}
	}
	for _, c := range cols {
		if _, in := lowerScope[strings.ToLower(c)]; in {
			out[c] = struct{}{}
		}
	}
	return out
}
