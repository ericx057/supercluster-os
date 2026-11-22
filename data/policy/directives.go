package policy

// ResolveActiveDirectives reads the engine's bundle, not a role-keyed lookup, and checks
// its tenant. ok false means nothing recovered: fail closed if restrictions were required.
func ResolveActiveDirectives(svc *Service, caller Caller, op Operation) (ResolvedAllow, bool, error) {
	if svc == nil {
		return ResolvedAllow{}, false, nil
	}
	b := svc.ActiveBundle()
	if b == nil || b.Tenant != caller.TenantID {
		return ResolvedAllow{}, false, nil
	}
	_, allowMatches := MatchRules(b.Policy, caller.Role, op)
	if len(allowMatches) == 0 {
		return ResolvedAllow{}, false, nil
	}
	resolved, err := ResolveAllowSet(allowMatches, caller)
	if err != nil {
		// A row_filter that will not compile must deny, not become an unfiltered read.
		return ResolvedAllow{}, false, err
	}
	return applyColumnScope(resolved, op), true, nil
}
