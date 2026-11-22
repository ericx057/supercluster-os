package policy

import (
	"sort"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func findRule(t *testing.T, p Policy, agent, source string, opIndex int) OperationRule {
	t.Helper()
	ap, ok := p.Agents[agent]
	if !ok {
		t.Fatalf("agent %q not in policy", agent)
	}
	sp, ok := ap.Sources[source]
	if !ok {
		t.Fatalf("source %q not in agent %q", source, agent)
	}
	if opIndex < 0 || opIndex >= len(sp.Operations) {
		t.Fatalf("opIndex %d out of range for %s/%s (len=%d)", opIndex, agent, source, len(sp.Operations))
	}
	return sp.Operations[opIndex]
}

func TestPrecedence_TenantDeny_WinsOverAllAllows(t *testing.T) {
	src := `
schema_version: 1
defaults:
  deny:
    - source: bigquery_prod
      reason: tenant-wide block
agents:
  finance_agent:
    deny:
      - source: bigquery_prod
        reason: role also blocks
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	denies, allows := MatchRules(p, "finance_agent", op)
	if len(denies) == 0 {
		t.Fatalf("want >=1 deny match, got 0 (allows=%d)", len(allows))
	}
	dr := ResolveDeny(denies)
	if dr.Reason != ReasonTenantDeny {
		t.Fatalf("Reason = %q, want %q", dr.Reason, ReasonTenantDeny)
	}
}

func TestPrecedence_RoleDeny_WinsOverAllow(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: bigquery_prod
        reason: role block
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	denies, _ := MatchRules(p, "finance_agent", op)
	if len(denies) == 0 {
		t.Fatalf("want >=1 deny match, got 0")
	}
	dr := ResolveDeny(denies)
	if dr.Reason != ReasonRoleDeny {
		t.Fatalf("Reason = %q, want %q", dr.Reason, ReasonRoleDeny)
	}
}

func TestPrecedence_MoreSpecificAllow_Beats_Wildcard(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: "*"
          - verb: read
            tables_match: "^acc.*$"
          - verb: read
            tables: [accounts]
`
	p := mustParse(t, src).AssignRuleIDs()
	specific := findRule(t, p, "finance_agent", "bigquery_prod", 2)
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	if len(allows) < 2 {
		t.Fatalf("want >=2 allow matches, got %d", len(allows))
	}
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if resolved.PrimaryRuleID != specific.ID {
		t.Fatalf("PrimaryRuleID = %q, want %q", resolved.PrimaryRuleID, specific.ID)
	}
}

func TestPrecedence_SpecificityTie_FirstDeclared_Wins(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints: ["op.limit < 100"]
          - verb: read
            tables: [accounts]
            constraints: ["op.limit < 50"]
`
	p := mustParse(t, src).AssignRuleIDs()
	first := findRule(t, p, "finance_agent", "bigquery_prod", 0)
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	if len(allows) < 2 {
		t.Fatalf("want >=2 allow matches, got %d", len(allows))
	}
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if resolved.PrimaryRuleID != first.ID {
		t.Fatalf("PrimaryRuleID = %q, want first-declared %q", resolved.PrimaryRuleID, first.ID)
	}
}

func TestPrecedence_RowFilterUnion_AcrossAllows(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables_match: "^acc.*$"
            row_filter: "row['region'] == 'eu'"
          - verb: read
            tables: [accounts]
            row_filter: "row['tier'] == 'gold'"
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if resolved.RowFilter.Root.Op != core.FilterOpAnd {
		t.Fatalf("RowFilter.Root.Op = %v, want FilterOpAnd", resolved.RowFilter.Root.Op)
	}
	children := resolved.RowFilter.Root.Children
	if len(children) != 2 {
		t.Fatalf("RowFilter.Root.Children len = %d, want 2 (got %+v)", len(children), children)
	}
	if children[0].Field != "region" {
		t.Fatalf("children[0].Field = %q, want %q", children[0].Field, "region")
	}
	if gotRegion, ok := core.UnwrapPlaintext(children[0].Values[0]); !ok || gotRegion != "eu" {
		t.Fatalf("children[0] value = %v (ok=%v), want %q", gotRegion, ok, "eu")
	}
	if children[1].Field != "tier" {
		t.Fatalf("children[1].Field = %q, want %q", children[1].Field, "tier")
	}
	if gotTier, ok := core.UnwrapPlaintext(children[1].Values[0]); !ok || gotTier != "gold" {
		t.Fatalf("children[1] value = %v (ok=%v), want %q", gotTier, ok, "gold")
	}
}

func TestResolveAllowSet_AndJoinsRowFilters(t *testing.T) {
	a := OperationRule{ID: "rA", Verb: VerbRead, Wildcard: true, RowFilter: "row['tenant_id'] == caller.tenant_id"}
	b := OperationRule{ID: "rB", Verb: VerbRead, Tables: []string{"accounts"}, RowFilter: "row['region'] == 'eu'"}
	matches := []Match{
		{Rule: a, Source: "bq", Specificity: 1},
		{Rule: b, Source: "bq", Specificity: 3},
	}
	caller := Caller{TenantID: "acme"}
	resolved, err := ResolveAllowSet(matches, caller)
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if resolved.RowFilter.Root.Op != core.FilterOpAnd {
		t.Fatalf("RowFilter.Root.Op = %v, want FilterOpAnd", resolved.RowFilter.Root.Op)
	}
	children := resolved.RowFilter.Root.Children
	if len(children) != 2 {
		t.Fatalf("RowFilter.Root.Children len = %d, want 2 (got %+v)", len(children), children)
	}
	if children[0].Op != core.FilterOpEq || children[0].Field != "tenant_id" {
		t.Fatalf("children[0] = %+v, want op=Eq field=tenant_id", children[0])
	}
	gotTenant, ok := core.UnwrapPlaintext(children[0].Values[0])
	if !ok || gotTenant != "acme" {
		t.Fatalf("children[0] value = %v (ok=%v), want caller-bound %q", gotTenant, ok, "acme")
	}
	if children[1].Op != core.FilterOpEq || children[1].Field != "region" {
		t.Fatalf("children[1] = %+v, want op=Eq field=region", children[1])
	}
	gotRegion, ok := core.UnwrapPlaintext(children[1].Values[0])
	if !ok || gotRegion != "eu" {
		t.Fatalf("children[1] value = %v (ok=%v), want literal %q", gotRegion, ok, "eu")
	}
}

func TestResolveAllowSet_UncompilableRowFilter_FailsClosed(t *testing.T) {
	bad := OperationRule{ID: "rBad", Verb: VerbRead, Wildcard: true, RowFilter: "size(row) > 0"}
	matches := []Match{{Rule: bad, Source: "bq", Specificity: 1}}
	resolved, err := ResolveAllowSet(matches, Caller{})
	if err == nil {
		t.Fatal("ResolveAllowSet succeeded on an uncompilable row_filter; must fail closed")
	}
	if resolved.RowFilter.Root.Op != core.FilterOpUnspecified || len(resolved.AppliedRuleIDs) != 0 {
		t.Fatalf("ResolveAllowSet returned a non-zero ResolvedAllow on error: %+v", resolved)
	}
}

func TestPrecedence_ColumnExcludeUnion_AcrossAllows(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: "*"
            columns:
              exclude: [ssn, dob]
          - verb: read
            tables: [accounts]
            columns:
              exclude: [dob, salary]
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	want := []string{"dob", "salary", "ssn"}
	if !sort.StringsAreSorted(resolved.ColumnExclude) {
		t.Fatalf("ColumnExclude must be sorted: %v", resolved.ColumnExclude)
	}
	if len(resolved.ColumnExclude) != len(want) {
		t.Fatalf("ColumnExclude = %v, want %v", resolved.ColumnExclude, want)
	}
	for i, c := range want {
		if resolved.ColumnExclude[i] != c {
			t.Fatalf("ColumnExclude[%d] = %q, want %q (full=%v)", i, resolved.ColumnExclude[i], c, resolved.ColumnExclude)
		}
	}
}

func TestPrecedence_ConstraintsAndAcrossAllows(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: "*"
            constraints: ["op.limit < 1000"]
          - verb: read
            tables: [accounts]
            constraints: ["op.region == 'eu'"]
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if len(resolved.ConstraintExprs) != 2 {
		t.Fatalf("ConstraintExprs len = %d, want 2 (got %v)", len(resolved.ConstraintExprs), resolved.ConstraintExprs)
	}
	if resolved.ConstraintExprs[0] != "op.limit < 1000" || resolved.ConstraintExprs[1] != "op.region == 'eu'" {
		t.Fatalf("ConstraintExprs = %v, want [\"op.limit < 1000\", \"op.region == 'eu'\"]", resolved.ConstraintExprs)
	}
}

func TestPrecedence_FiltersRequiredUnion_AcrossAllows(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: "*"
            filters_required: [tenant_id, region]
          - verb: read
            tables: [accounts]
            filters_required: [region, dept]
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	want := []string{"dept", "region", "tenant_id"}
	if len(resolved.FiltersRequired) != len(want) {
		t.Fatalf("FiltersRequired = %v, want %v", resolved.FiltersRequired, want)
	}
	for i, f := range want {
		if resolved.FiltersRequired[i] != f {
			t.Fatalf("FiltersRequired[%d] = %q, want %q (full=%v)", i, resolved.FiltersRequired[i], f, resolved.FiltersRequired)
		}
	}
}

func TestPrecedence_RateLimits_MostRestrictive_Wins(t *testing.T) {
	a := OperationRule{ID: "rA", Verb: VerbRead, Wildcard: true}
	b := OperationRule{ID: "rB", Verb: VerbRead, Tables: []string{"accounts"}}
	c := OperationRule{ID: "rC", Verb: VerbRead, Tables: []string{"accounts"}}
	matches := []Match{
		{Rule: a, Source: "bq", Specificity: 1, RoleLimits: nil},
		{Rule: b, Source: "bq", Specificity: 3, RoleLimits: &RateLimits{ReadsPerMin: 100, WritesPerMin: 200, BytesPerMin: 0}},
		{Rule: c, Source: "bq", Specificity: 3, RoleLimits: &RateLimits{ReadsPerMin: 50, WritesPerMin: 0, BytesPerMin: 2_000_000}},
	}
	resolved, err := ResolveAllowSet(matches, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if resolved.RateLimits == nil {
		t.Fatalf("RateLimits must not be nil")
	}
	if resolved.RateLimits.ReadsPerMin != 50 {
		t.Fatalf("ReadsPerMin = %d, want 50", resolved.RateLimits.ReadsPerMin)
	}
}

func TestPrecedence_CostCaps_MostRestrictive_Wins(t *testing.T) {
	a := OperationRule{
		ID: "rA", Verb: VerbRead, Wildcard: true,
		CostCaps: &CostCaps{BigQueryBytesPerDay: 1_000_000_000, SnowflakeCreditsPerDay: 50},
	}
	b := OperationRule{
		ID: "rB", Verb: VerbRead, Tables: []string{"accounts"},
		CostCaps: &CostCaps{BigQueryBytesPerDay: 500_000_000, SnowflakeCreditsPerDay: 75},
	}
	c := OperationRule{ID: "rC", Verb: VerbRead, Tables: []string{"accounts"}}
	matches := []Match{
		{Rule: a, Source: "bq", Specificity: 1, RoleCostCaps: nil},
		{Rule: b, Source: "bq", Specificity: 3, RoleCostCaps: &CostCaps{BigQueryBytesPerDay: 0, SnowflakeCreditsPerDay: 80}},
		{Rule: c, Source: "bq", Specificity: 3, RoleCostCaps: &CostCaps{BigQueryBytesPerDay: 750_000_000, SnowflakeCreditsPerDay: 0}},
	}
	resolved, err := ResolveAllowSet(matches, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if resolved.CostCaps == nil {
		t.Fatalf("CostCaps must not be nil")
	}
	if resolved.CostCaps.BigQueryBytesPerDay != 500_000_000 {
		t.Fatalf("BigQueryBytesPerDay = %d, want 500000000", resolved.CostCaps.BigQueryBytesPerDay)
	}
	if resolved.CostCaps.SnowflakeCreditsPerDay != 50 {
		t.Fatalf("SnowflakeCreditsPerDay = %v, want 50", resolved.CostCaps.SnowflakeCreditsPerDay)
	}
}

func TestPrecedence_AuditRuleIDs_RecordedOnAllow(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 100
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: analytics
            tables: "*"
            row_filter: "row['region'] == 'eu'"
            columns:
              include: [id, name]
              exclude: [ssn]
            redact_response: [email]
            approval_required: [security]
            audit_required: true
          - verb: read
            schema: analytics
            tables: [accounts]
            row_filter: "row['tier'] == 'gold'"
            columns:
              include: [name, balance]
              exclude: [dob]
            redact_response: [phone, email]
            approval_required: [finance, security]
`
	p := mustParse(t, src).AssignRuleIDs()
	r0 := findRule(t, p, "finance_agent", "bigquery_prod", 0)
	r1 := findRule(t, p, "finance_agent", "bigquery_prod", 1)
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Schema: "analytics", Table: "accounts"}
	_, allows := MatchRules(p, "finance_agent", op)
	resolved, err := ResolveAllowSet(allows, Caller{})
	if err != nil {
		t.Fatalf("ResolveAllowSet: %v", err)
	}
	if len(resolved.AppliedRuleIDs) != 2 {
		t.Fatalf("AppliedRuleIDs len = %d, want 2 (got %v)", len(resolved.AppliedRuleIDs), resolved.AppliedRuleIDs)
	}
	seen := map[RuleID]bool{}
	for _, id := range resolved.AppliedRuleIDs {
		seen[id] = true
	}
	if !seen[r0.ID] || !seen[r1.ID] {
		t.Fatalf("AppliedRuleIDs %v must contain both %q and %q", resolved.AppliedRuleIDs, r0.ID, r1.ID)
	}
}

func TestPrecedence_AuditRuleIDs_RecordedOnDeny(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: bigquery_prod
        reason: role block
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`
	p := mustParse(t, src).AssignRuleIDs()
	op := Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
	denies, _ := MatchRules(p, "finance_agent", op)
	if len(denies) == 0 {
		t.Fatalf("want >=1 deny match")
	}
	dr := ResolveDeny(denies)
	if dr.RuleID == "" {
		t.Fatalf("DenyResolution.RuleID empty, want non-empty (matches=%v)", denies)
	}
	if !strings.Contains(string(dr.RuleID), "deny") && !strings.Contains(string(dr.RuleID), "bigquery_prod") {
		t.Fatalf("DenyResolution.RuleID = %q does not reference the deny source", dr.RuleID)
	}
}

func TestPrecedence_NoAllowMatches_DenyByDefault(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: write
            tables: [ledger]
          - verb: read
            schema: analytics
            tables: [ledger]
          - verb: read
            tables: [accounts]
          - verb: read
            tables: "*"
            tables_exclude: [ledger]
`
	p := mustParse(t, src).AssignRuleIDs()
	type tc struct {
		name string
		role string
		op   Operation
	}
	cases := []tc{
		{"siblings_do_not_fit", "finance_agent", Operation{Verb: VerbRead, Source: "bigquery_prod", Schema: "warehouse", Table: "ledger"}},
		{"missing_source", "finance_agent", Operation{Verb: VerbRead, Source: "snowflake_prod", Table: "accounts"}},
		{"missing_role", "marketing_agent", Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}},
	}
	for _, c := range cases {
		denies, allows := MatchRules(p, c.role, c.op)
		if len(allows) != 0 {
			t.Fatalf("[%s] want 0 allow matches, got %d", c.name, len(allows))
		}
		if len(denies) != 0 {
			t.Fatalf("[%s] want 0 deny matches for an unmatched op, got %d", c.name, len(denies))
		}
		resolved, err := ResolveAllowSet(allows, Caller{})
		if err != nil {
			t.Fatalf("[%s] ResolveAllowSet: %v", c.name, err)
		}
		if len(resolved.AppliedRuleIDs) != 0 {
			t.Fatalf("[%s] AppliedRuleIDs must be empty when no allow matched, got %v", c.name, resolved.AppliedRuleIDs)
		}
		if resolved.PrimaryRuleID != "" {
			t.Fatalf("[%s] PrimaryRuleID must be empty when no allow matched, got %q", c.name, resolved.PrimaryRuleID)
		}
	}
}

func TestMatchRules_RolelessCallerNeverMatchesEmptyStringAgent(t *testing.T) {
	p := Policy{SchemaVersion: SupportedSchemaVersion, Agents: map[string]AgentPolicy{
		"": {Sources: map[string]SourcePolicy{
			"app_db": {Operations: []OperationRule{{Verb: VerbRead, Wildcard: true}}},
		}},
	}}
	op := Operation{Verb: VerbRead, Source: "app_db", Table: "orders"}

	denies, allows := MatchRules(p, "", op)
	if len(allows) != 0 {
		t.Fatalf("a roleless caller must not match an agent literally named \"\", got %d allow matches", len(allows))
	}
	if len(denies) != 0 {
		t.Fatalf("no deny rules configured, want 0 deny matches, got %d", len(denies))
	}
}
