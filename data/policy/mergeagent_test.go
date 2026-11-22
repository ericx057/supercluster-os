package policy

import "testing"

func TestMergeAgentPolicies_KeepsBothCollidingRuleSets(t *testing.T) {
	caps := AgentPolicy{
		Sources: map[string]SourcePolicy{"app_db": {Operations: []OperationRule{
			{Verb: VerbRead, Schema: "public", Wildcard: true},
		}}},
		RateLimits: &RateLimits{ReadsPerMin: 600, WritesPerMin: 60, BytesPerMin: 1073741824},
	}
	isolation := AgentPolicy{
		Description: "Default reader; locked to caller's tenant",
		Sources: map[string]SourcePolicy{"app_db": {Operations: []OperationRule{
			{Verb: VerbRead, Schema: "public", Wildcard: true,
				RowFilter: "row['tenant_id'] == caller.tenant_id", FiltersRequired: []string{"tenant_id"}},
		}}},
	}

	got := MergeAgentPolicies("application_agent", caps, isolation)

	ops := got.Sources["app_db"].Operations
	if len(ops) != 2 {
		t.Fatalf("both rules must survive the merge, got %d: %+v", len(ops), ops)
	}
	var sawFilter, sawUnfiltered bool
	for _, op := range ops {
		if op.RowFilter != "" {
			sawFilter = true
		} else {
			sawUnfiltered = true
		}
	}
	if !sawFilter || !sawUnfiltered {
		t.Fatalf("merge dropped a rule set: filtered=%v unfiltered=%v", sawFilter, sawUnfiltered)
	}
	if got.RateLimits == nil || got.RateLimits.ReadsPerMin != 600 {
		t.Fatalf("rate caps must survive the merge, got %+v", got.RateLimits)
	}
}

func TestMergeAgentPolicies_DedupesIdenticalRules(t *testing.T) {
	one := AgentPolicy{Sources: map[string]SourcePolicy{"app_db": {Operations: []OperationRule{
		{Verb: VerbRead, Schema: "public", Wildcard: true},
	}}}}
	got := MergeAgentPolicies("application_agent", one, one)
	if n := len(got.Sources["app_db"].Operations); n != 1 {
		t.Fatalf("identical rules must dedupe to 1, got %d", n)
	}
}

func TestMergeAgentPolicies_KeepsDistinctVerbsOnOneSource(t *testing.T) {
	write := AgentPolicy{Sources: map[string]SourcePolicy{"ledger": {Operations: []OperationRule{
		{Verb: VerbWrite, Schema: "ledger", Tables: []string{"transactions"}, AuditRequired: true},
	}}}}
	read := AgentPolicy{Sources: map[string]SourcePolicy{"ledger": {Operations: []OperationRule{
		{Verb: VerbRead, Schema: "ledger", Tables: []string{"accounts"}},
	}}}}
	got := MergeAgentPolicies("finance_agent", write, read)
	if n := len(got.Sources["ledger"].Operations); n != 2 {
		t.Fatalf("a write rule and a read rule must both survive, got %d", n)
	}
}

func TestMergeAgentPolicies_KeepsDisjointSources(t *testing.T) {
	a := AgentPolicy{Sources: map[string]SourcePolicy{"ledger": {Operations: []OperationRule{
		{Verb: VerbRead, Schema: "ledger", Wildcard: true},
	}}}}
	b := AgentPolicy{Sources: map[string]SourcePolicy{"warehouse": {Operations: []OperationRule{
		{Verb: VerbWrite, Schema: "wh", Wildcard: true},
	}}}}
	got := MergeAgentPolicies("finance_agent", a, b)
	if len(got.Sources) != 2 {
		t.Fatalf("disjoint sources must both survive, got %v", got.Sources)
	}
	if len(got.Sources["ledger"].Operations) != 1 || len(got.Sources["warehouse"].Operations) != 1 {
		t.Fatalf("a disjoint source lost its rules: %+v", got.Sources)
	}
}

func TestMergeAgentPolicies_UnionsDenyWithoutAliasing(t *testing.T) {
	a := AgentPolicy{Deny: []DenyRule{{Source: "payroll"}}}
	b := AgentPolicy{Deny: []DenyRule{{Source: "hr"}}}
	got := MergeAgentPolicies("reporter", a, b)
	if len(got.Deny) != 2 {
		t.Fatalf("deny rules must union, got %+v", got.Deny)
	}
	got.Deny[0].Source = "mutated"
	if a.Deny[0].Source != "payroll" {
		t.Fatal("merge result must not alias the input's Deny slice")
	}
}

func TestMergeAgentPolicies_DoesNotAliasOperationRuleFields(t *testing.T) {
	a := AgentPolicy{Sources: map[string]SourcePolicy{"src": {Operations: []OperationRule{{
		Verb:             VerbRead,
		Tables:           []string{"orders"},
		TablesExclude:    []string{"secrets"},
		FiltersRequired:  []string{"tenant_id"},
		Constraints:      []string{"limit <= 100"},
		ApprovalRequired: []string{"security"},
		RedactResponse:   []string{"ssn"},
		Columns:          &ColumnScope{Include: []string{"id"}, Exclude: []string{"pii"}},
		CostCaps:         &CostCaps{BigQueryBytesPerDay: 100},
	}}}}}
	got := MergeAgentPolicies("x", a, AgentPolicy{})

	op := got.Sources["src"].Operations[0]
	op.Tables[0] = "mutated"
	op.TablesExclude[0] = "mutated"
	op.FiltersRequired[0] = "mutated"
	op.Constraints[0] = "mutated"
	op.ApprovalRequired[0] = "mutated"
	op.RedactResponse[0] = "mutated"
	op.Columns.Include[0] = "mutated"
	op.Columns.Exclude[0] = "mutated"
	op.CostCaps.BigQueryBytesPerDay = 999

	orig := a.Sources["src"].Operations[0]
	for name, got := range map[string]string{
		"Tables":           orig.Tables[0],
		"TablesExclude":    orig.TablesExclude[0],
		"FiltersRequired":  orig.FiltersRequired[0],
		"Constraints":      orig.Constraints[0],
		"ApprovalRequired": orig.ApprovalRequired[0],
		"RedactResponse":   orig.RedactResponse[0],
		"Columns.Include":  orig.Columns.Include[0],
		"Columns.Exclude":  orig.Columns.Exclude[0],
	} {
		if got == "mutated" {
			t.Errorf("%s aliases the input slice", name)
		}
	}
	if orig.CostCaps.BigQueryBytesPerDay != 100 {
		t.Error("CostCaps aliases the input pointer")
	}
}

func TestMergeAgentPolicies_RateLimitsTakeMinimum(t *testing.T) {
	a := AgentPolicy{RateLimits: &RateLimits{ReadsPerMin: 600}}
	b := AgentPolicy{RateLimits: &RateLimits{ReadsPerMin: 100, WritesPerMin: 5}}
	got := MergeAgentPolicies("x", a, b)
	if got.RateLimits.ReadsPerMin != 100 || got.RateLimits.WritesPerMin != 5 {
		t.Fatalf("want the stricter caps, got %+v", got.RateLimits)
	}
}

func TestMergeAgentPolicies_SameRuleSetEitherWay(t *testing.T) {
	a := AgentPolicy{
		RateLimits: &RateLimits{ReadsPerMin: 600},
		Sources: map[string]SourcePolicy{"app_db": {Operations: []OperationRule{
			{Verb: VerbRead, Wildcard: true},
		}}},
	}
	b := AgentPolicy{Sources: map[string]SourcePolicy{"app_db": {Operations: []OperationRule{
		{Verb: VerbRead, Wildcard: true, RowFilter: "row['t'] == caller.tenant_id"},
	}}}}

	ids := func(p AgentPolicy) map[RuleID]bool {
		out := map[RuleID]bool{}
		for src, sp := range p.Sources {
			for _, op := range sp.Operations {
				out[computeRuleID("x", src, op)] = true
			}
		}
		return out
	}
	ab, ba := ids(MergeAgentPolicies("x", a, b)), ids(MergeAgentPolicies("x", b, a))
	if len(ab) != len(ba) || len(ab) != 2 {
		t.Fatalf("rule sets differ by size: ab=%d ba=%d", len(ab), len(ba))
	}
	for id := range ab {
		if !ba[id] {
			t.Fatalf("rule %s present in one order only", id)
		}
	}
	if got := MergeAgentPolicies("x", b, a); got.RateLimits == nil || got.RateLimits.ReadsPerMin != 600 {
		t.Fatalf("rate caps must survive regardless of fold order, got %+v", got.RateLimits)
	}
}

func TestMergeAgentPolicies_FoldOfRealLibraryIsStrictlyStricter(t *testing.T) {
	refs, err := Library()
	if err != nil {
		t.Fatalf("Library: %v", err)
	}
	var folded AgentPolicy
	var sources int
	for _, rp := range refs {
		ap, ok := rp.Policy.Agents["application_agent"]
		if !ok {
			continue
		}
		sources++
		folded = MergeAgentPolicies("application_agent", folded, ap)
	}
	if sources < 2 {
		t.Fatalf("expected application_agent in at least 2 library files, found %d", sources)
	}

	p := Policy{SchemaVersion: SupportedSchemaVersion,
		Agents: map[string]AgentPolicy{"application_agent": folded}}.AssignRuleIDs()

	op := Operation{Verb: VerbRead, Source: "app_db", Schema: "public", Table: "orders"}
	_, allow := MatchRules(p, "application_agent", op)
	if len(allow) < 2 {
		t.Fatalf("both library rules must match one read, got %d", len(allow))
	}
	res, err := ResolveAllowSet(allow, Caller{TenantID: "acme", Role: "application_agent"})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}

	if res.RowFilter.Root.Op == 0 {
		t.Error("the fold lost the tenant row filter: an unfiltered rule relaxed a filtered one")
	}
	var requiresTenant bool
	for _, f := range res.FiltersRequired {
		if f == "tenant_id" {
			requiresTenant = true
		}
	}
	if !requiresTenant {
		t.Errorf("the fold lost filters_required=[tenant_id], got %v", res.FiltersRequired)
	}
	if res.RateLimits == nil || res.RateLimits.ReadsPerMin == 0 {
		t.Errorf("the fold lost the rate caps, got %+v", res.RateLimits)
	}
}
