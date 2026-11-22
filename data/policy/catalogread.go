package policy

import "time"

// CatalogReadable reports discovery visibility: inapplicable grants dropped, constrained allows optionally hidden.
// Hiding instead of evaluating means MCP discovery cannot fail open.
func CatalogReadable(p Policy, caller Caller, op Operation, now time.Time, hideConstrained bool) bool {
	deny, allow := MatchRules(p, caller.Role, op)
	allow = dropInapplicableGrantRules(allow, caller, now)
	if len(deny) > 0 || len(allow) == 0 {
		return false
	}
	res, err := ResolveAllowSet(allow, caller)
	return err == nil && !(hideConstrained && len(res.ConstraintExprs) > 0)
}
