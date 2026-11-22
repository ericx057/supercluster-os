package policy

import "sort"

// MergeAgentPolicies unions both definitions' rules and lets precedence resolve them,
// which is stricter than picking either. The result shares nothing with its inputs.
func MergeAgentPolicies(agent string, a, b AgentPolicy) AgentPolicy {
	out := AgentPolicy{
		Description: firstNonEmpty(a.Description, b.Description),
		RateLimits:  MergeRateLimitsMin(a.RateLimits, b.RateLimits),
		CostCaps:    MergeCostCapsMin(a.CostCaps, b.CostCaps),
		Audit:       mostVerboseAudit(a.Audit, b.Audit),
		Aggregation: maxAggregation(a.Aggregation, b.Aggregation),
	}
	if a.Notifications != nil {
		cp := *a.Notifications
		out.Notifications = &cp
	} else if b.Notifications != nil {
		cp := *b.Notifications
		out.Notifications = &cp
	}

	out.Deny = unionDenyRules(a.Deny, b.Deny)

	if len(a.Sources) > 0 || len(b.Sources) > 0 {
		out.Sources = map[string]SourcePolicy{}
		for _, src := range sortedSourceNames(a.Sources, b.Sources) {
			out.Sources[src] = SourcePolicy{
				Operations: unionOperations(agent, src, a.Sources[src].Operations, b.Sources[src].Operations),
			}
		}
	}
	return out
}

// unionOperations keeps a-then-b order and dedupes on computeRuleID.
func unionOperations(agent, source string, a, b []OperationRule) []OperationRule {
	seen := make(map[RuleID]bool, len(a)+len(b))
	out := make([]OperationRule, 0, len(a)+len(b))
	for _, ops := range [][]OperationRule{a, b} {
		for _, op := range ops {
			id := computeRuleID(agent, source, op)
			if seen[id] {
				continue
			}
			seen[id] = true
			out = append(out, cloneOperationRule(op))
		}
	}
	return out
}

// tablesRegex is shared as-is: it is compiled at parse time and read-only.
func cloneOperationRule(op OperationRule) OperationRule {
	out := op
	out.Tables = append([]string(nil), op.Tables...)
	out.TablesExclude = append([]string(nil), op.TablesExclude...)
	out.FiltersRequired = append([]string(nil), op.FiltersRequired...)
	out.ApprovalRequired = append([]string(nil), op.ApprovalRequired...)
	out.RedactResponse = append([]string(nil), op.RedactResponse...)
	out.Constraints = append([]string(nil), op.Constraints...)
	if op.Columns != nil {
		cp := *op.Columns
		cp.Include = append([]string(nil), op.Columns.Include...)
		cp.Exclude = append([]string(nil), op.Columns.Exclude...)
		out.Columns = &cp
	}
	if op.CostCaps != nil {
		cp := *op.CostCaps
		out.CostCaps = &cp
	}
	return out
}

func unionDenyRules(a, b []DenyRule) []DenyRule {
	seen := map[string]bool{}
	out := make([]DenyRule, 0, len(a)+len(b))
	for _, rules := range [][]DenyRule{a, b} {
		for _, d := range rules {
			if seen[d.Source] {
				continue
			}
			seen[d.Source] = true
			out = append(out, d)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sortedSourceNames(ms ...map[string]SourcePolicy) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range ms {
		for k := range m {
			if !seen[k] {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	sort.Strings(out)
	return out
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// mostVerboseAudit keeps the louder setting (full > metadata > other) so a merge
// cannot downgrade it.
func mostVerboseAudit(a, b *AuditConfig) *AuditConfig {
	rank := func(c *AuditConfig) int {
		if c == nil {
			return 0
		}
		switch c.Level {
		case AuditLevelFull:
			return 3
		case AuditLevelMetadata:
			return 2
		default:
			return 1
		}
	}
	if rank(a) >= rank(b) {
		if a == nil {
			return nil
		}
		cp := *a
		return &cp
	}
	cp := *b
	return &cp
}
