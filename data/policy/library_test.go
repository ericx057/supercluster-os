package policy

import (
	"sort"
	"strings"
	"testing"
)

type permissiveCatalog struct {
	schemas map[string][]string
}

func newPermissiveCatalog() *permissiveCatalog {
	return &permissiveCatalog{
		schemas: map[string][]string{
			"public":  {"accounts", "audit", "events", "ledger", "orders"},
			"ledger":  {"accounts", "transactions", "balances"},
			"reports": {"daily_revenue", "monthly_summary"},
		},
	}
}

func (p *permissiveCatalog) Tables(schema string) []string {
	cp := append([]string(nil), p.schemas[schema]...)
	return cp
}

func (p *permissiveCatalog) ColumnType(schema, table, column string) (string, bool) {
	return "numeric", true
}

func TestLibrary_LoadsAllReferencePolicies(t *testing.T) {
	t.Parallel()
	lib, err := Library()
	if err != nil {
		t.Fatalf("Library() returned error: %v", err)
	}
	if got, want := len(lib), 6; got != want {
		t.Fatalf("Library() returned %d entries, want %d", got, want)
	}
	want := []string{
		"audit_required_writes",
		"least_privilege",
		"pii_protection",
		"rate_caps_default",
		"tenant_isolation",
		"two_person_restricted",
	}
	names := make([]string, len(lib))
	for i, rp := range lib {
		names[i] = rp.Name
	}
	if !sort.StringsAreSorted(names) {
		t.Errorf("Library() names not sorted: %v", names)
	}
	for i, w := range want {
		if names[i] != w {
			t.Errorf("Library()[%d].Name = %q, want %q", i, names[i], w)
		}
	}
}

func TestLibrary_TenantIsolation_AddsRowFilter(t *testing.T) {
	t.Parallel()
	rp := mustEntry(t, "tenant_isolation")
	ap, ok := rp.Policy.Agents["application_agent"]
	if !ok {
		t.Fatalf("application_agent missing from tenant_isolation policy")
	}
	src, ok := ap.Sources["app_db"]
	if !ok {
		t.Fatalf("app_db source missing")
	}
	if len(src.Operations) == 0 {
		t.Fatalf("app_db has no operations")
	}
	rf := src.Operations[0].RowFilter
	if rf == "" {
		t.Fatalf("first allow rule has empty row_filter")
	}
	if !strings.Contains(rf, "caller.tenant_id") {
		t.Errorf("row_filter %q does not reference caller.tenant_id", rf)
	}
}

func TestLibrary_PIIProtection_RedactsSSN_DOB(t *testing.T) {
	t.Parallel()
	rp := mustEntry(t, "pii_protection")
	found := false
	for _, ap := range rp.Policy.Agents {
		for _, sp := range ap.Sources {
			for _, op := range sp.Operations {
				redactSet := toSet(op.RedactResponse)
				if _, ok := redactSet["pii_ssn"]; !ok {
					continue
				}
				if _, ok := redactSet["pii_dob"]; !ok {
					continue
				}
				found = true
			}
		}
	}
	if !found {
		t.Errorf("no rule found containing redact_response: [pii_ssn, pii_dob]")
	}
}

func TestLibrary_LeastPrivilege_DefaultDeny(t *testing.T) {
	t.Parallel()
	rp := mustEntry(t, "least_privilege")
	denyCount := 0
	for _, ap := range rp.Policy.Agents {
		denyCount += len(ap.Deny)
	}
	if denyCount < 2 {
		t.Errorf("least_privilege policy has %d deny entries; want >= 2 to demonstrate broad default-deny", denyCount)
	}
}

func TestLibrary_AuditRequiredWrites_ForcesFull(t *testing.T) {
	t.Parallel()
	rp := mustEntry(t, "audit_required_writes")
	gotAgentFull := false
	gotRuleAuditWrite := false
	for _, ap := range rp.Policy.Agents {
		if ap.Audit != nil && ap.Audit.Level == AuditLevelFull {
			gotAgentFull = true
		}
		for _, sp := range ap.Sources {
			for _, op := range sp.Operations {
				if op.Verb == VerbWrite && op.AuditRequired {
					gotRuleAuditWrite = true
				}
			}
		}
	}
	if !gotAgentFull {
		t.Errorf("expected agent-level audit.level == full")
	}
	if !gotRuleAuditWrite {
		t.Errorf("expected write rule with audit_required: yes")
	}
}

func TestLibrary_TwoPersonRestricted_FlagsRestrictedScope(t *testing.T) {
	t.Parallel()
	rp := mustEntry(t, "two_person_restricted")
	found := false
	for _, ap := range rp.Policy.Agents {
		for _, sp := range ap.Sources {
			for _, op := range sp.Operations {
				if op.Columns == nil {
					continue
				}
				if len(op.Columns.Include) > 0 {
					found = true
				}
			}
		}
	}
	if !found {
		t.Errorf("expected at least one rule with columns.include non-empty")
	}
}

func TestLibrary_RateCapsDefault_AppliedAcrossAgents(t *testing.T) {
	t.Parallel()
	rp := mustEntry(t, "rate_caps_default")
	if len(rp.Policy.Agents) == 0 {
		t.Fatalf("rate_caps_default has no agents")
	}
	for name, ap := range rp.Policy.Agents {
		if ap.RateLimits == nil {
			t.Errorf("agent %q has nil RateLimits; defaults block did not merge", name)
			continue
		}
		if ap.RateLimits.ReadsPerMin == 0 && ap.RateLimits.WritesPerMin == 0 && ap.RateLimits.BytesPerMin == 0 {
			t.Errorf("agent %q has all-zero rate limits; defaults block did not merge", name)
		}
	}
}

func TestLibrary_AllPolicies_PassValidator(t *testing.T) {
	t.Parallel()
	lib, err := Library()
	if err != nil {
		t.Fatalf("Library() returned error: %v", err)
	}
	cat := newPermissiveCatalog()
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	for _, rp := range lib {
		issues := Validate(rp.Raw, rp.Policy, cat, env)
		for _, iss := range issues {
			if iss.Level == LevelError {
				t.Errorf("policy %q produced LevelError issue at %s line %d: %s", rp.Name, iss.Path, iss.Line, iss.Message)
			}
		}
	}
}

func TestLibrary_AllPolicies_RoundTrip_AssignsRuleIDsDeterministically(t *testing.T) {
	t.Parallel()
	lib, err := Library()
	if err != nil {
		t.Fatalf("Library() returned error: %v", err)
	}
	for _, rp := range lib {
		first := rp.Policy.AssignRuleIDs()
		second := rp.Policy.AssignRuleIDs()
		firstIDs := collectRuleIDs(first)
		secondIDs := collectRuleIDs(second)
		if len(firstIDs) != len(secondIDs) {
			t.Fatalf("policy %q: rule id slice lengths differ across AssignRuleIDs calls (%d vs %d)", rp.Name, len(firstIDs), len(secondIDs))
		}
		for i := range firstIDs {
			if firstIDs[i] != secondIDs[i] {
				t.Errorf("policy %q rule[%d]: id %q != %q across AssignRuleIDs calls", rp.Name, i, firstIDs[i], secondIDs[i])
			}
		}
	}
}

func mustEntry(t *testing.T, name string) ReferencePolicy {
	t.Helper()
	lib, err := Library()
	if err != nil {
		t.Fatalf("Library() returned error: %v", err)
	}
	for _, rp := range lib {
		if rp.Name == name {
			return rp
		}
	}
	t.Fatalf("library entry %q not found", name)
	return ReferencePolicy{}
}

func toSet(in []string) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for _, s := range in {
		out[s] = struct{}{}
	}
	return out
}

func collectRuleIDs(p Policy) []RuleID {
	agentNames := make([]string, 0, len(p.Agents))
	for name := range p.Agents {
		agentNames = append(agentNames, name)
	}
	sort.Strings(agentNames)
	var ids []RuleID
	for _, an := range agentNames {
		ap := p.Agents[an]
		srcNames := make([]string, 0, len(ap.Sources))
		for s := range ap.Sources {
			srcNames = append(srcNames, s)
		}
		sort.Strings(srcNames)
		for _, sn := range srcNames {
			for _, op := range ap.Sources[sn].Operations {
				ids = append(ids, op.ID)
			}
		}
	}
	return ids
}
