package policy

import "time"

// dropInapplicableGrantRules removes lapsed or other-agent grant rules; ordinary
// rules are never touched.
func dropInapplicableGrantRules(matches []Match, caller Caller, now time.Time) []Match {
	allApply := true
	for _, m := range matches {
		if !grantRuleApplies(m.Rule, caller, now) {
			allApply = false
			break
		}
	}
	if allApply {
		return matches
	}
	out := make([]Match, 0, len(matches))
	for _, m := range matches {
		if !grantRuleApplies(m.Rule, caller, now) {
			continue
		}
		out = append(out, m)
	}
	return out
}

func grantRuleApplies(r OperationRule, caller Caller, now time.Time) bool {
	if r.GrantID == "" {
		return true
	}
	if grantRuleExpired(r, now) {
		return false
	}
	return r.GrantAgentID == "" || r.GrantAgentID == caller.PolicyAgentID()
}

// Inclusive: at exactly GrantExpiresAt the grant is over.
func grantRuleExpired(r OperationRule, now time.Time) bool {
	return !r.GrantExpiresAt.IsZero() && !now.Before(r.GrantExpiresAt)
}

// grantIDFor credits no grant if any ordinary rule matched: grant rules only add
// restrictions, so the read was already allowed. With two grants, the first wins.
func grantIDFor(matches []Match) string {
	for _, m := range matches {
		if m.Rule.GrantID == "" {
			return ""
		}
	}
	for _, m := range matches {
		if m.Rule.GrantID != "" {
			return m.Rule.GrantID
		}
	}
	return ""
}
