package policy

import "time"

func ResolveActiveDirectives(svc *Service, caller Caller, op Operation) (ResolvedAllow, bool, error) {
	if svc == nil {
		return ResolvedAllow{}, false, nil
	}
	b := svc.ActiveBundle()
	if b == nil || b.Tenant != caller.TenantID {
		return ResolvedAllow{}, false, nil
	}
	denyMatches, allowMatches := MatchRules(b.Policy, caller.Role, op)
	if len(denyMatches) > 0 {
		return ResolvedAllow{}, false, nil
	}
	grantNow := op.Now
	if grantNow.IsZero() {
		if svc.clock != nil {
			grantNow = svc.clock.Now()
		} else {
			grantNow = time.Now()
		}
	}
	allowMatches = dropInapplicableGrantRules(allowMatches, caller, grantNow)
	if len(allowMatches) == 0 {
		return ResolvedAllow{}, false, nil
	}
	resolved, err := ResolveAllowSet(allowMatches, caller)
	if err != nil {
		return ResolvedAllow{}, false, err
	}
	return applyColumnScope(resolved, op), true, nil
}
