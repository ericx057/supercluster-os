package policy

import (
	"strings"
	"testing"
)

func mustParse(t *testing.T, src string) Policy {
	t.Helper()
	p, err := Parse([]byte(src))
	if err != nil {
		t.Fatalf("Parse failed: %v\n--- src ---\n%s", err, src)
	}
	return p
}

const minimalPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

func TestParse_MinimalPolicy_Roundtrip(t *testing.T) {
	p := mustParse(t, minimalPolicyYAML)
	if p.SchemaVersion != 1 {
		t.Fatalf("SchemaVersion = %d, want 1", p.SchemaVersion)
	}
	if len(p.Agents) != 1 {
		t.Fatalf("len(Agents) = %d, want 1", len(p.Agents))
	}
	ap, ok := p.Agents["finance_agent"]
	if !ok {
		t.Fatalf("agent finance_agent missing")
	}
	src, ok := ap.Sources["bigquery_prod"]
	if !ok {
		t.Fatalf("source bigquery_prod missing")
	}
	if len(src.Operations) != 1 {
		t.Fatalf("len(Operations) = %d, want 1", len(src.Operations))
	}
	op := src.Operations[0]
	if op.Verb != VerbRead {
		t.Fatalf("Verb = %q, want %q", op.Verb, VerbRead)
	}
}

func TestParse_SchemaVersionRequired(t *testing.T) {
	src := `
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for missing schema_version")
	}
	if !strings.Contains(err.Error(), "schema_version") {
		t.Fatalf("error %q must mention schema_version", err.Error())
	}
}

func TestParse_SchemaVersionUnknown_Rejected(t *testing.T) {
	src := `
schema_version: 99
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for unknown schema_version")
	}
	low := strings.ToLower(err.Error())
	if !(strings.Contains(low, "unsupported") || strings.Contains(low, "unknown") || strings.Contains(low, "not supported")) {
		t.Fatalf("error %q must mention unsupported/unknown", err.Error())
	}
}

func TestParse_AllVerbs(t *testing.T) {
	cases := []struct {
		yamlVerb string
		want     Verb
	}{
		{"read", VerbRead},
		{"write", VerbWrite},
		{"delete", VerbDelete},
		{"introspect", VerbIntrospect},
		{"subscribe", VerbSubscribe},
		{"saga_step", VerbSagaStep},
	}
	for _, c := range cases {
		t.Run(c.yamlVerb, func(t *testing.T) {
			src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: ` + c.yamlVerb + `
            tables: [t]
`
			p := mustParse(t, src)
			got := p.Agents["a"].Sources["s"].Operations[0].Verb
			if got != c.want {
				t.Fatalf("Verb = %q, want %q", got, c.want)
			}
		})
	}
}

func TestParse_ScopeWildcard(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: "*"
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if !op.Wildcard {
		t.Fatalf("Wildcard = false, want true")
	}
	if len(op.Tables) != 0 {
		t.Fatalf("Tables = %v, want empty/nil", op.Tables)
	}
}

func TestParse_ScopePattern_OK(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables_match: "ledger_.*"
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if op.TablesMatch != "ledger_.*" {
		t.Fatalf("TablesMatch = %q, want %q", op.TablesMatch, "ledger_.*")
	}
	rx := op.TablesPattern()
	if rx == nil {
		t.Fatalf("TablesPattern() returned nil, want compiled regex")
	}
	if !rx.MatchString("ledger_main") {
		t.Fatalf("compiled regex must match ledger_main")
	}
	if rx.MatchString("accounts") {
		t.Fatalf("compiled regex must not match accounts")
	}
}

func TestParse_PatternTooLong_Rejected(t *testing.T) {
	long := strings.Repeat("a", 257)
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables_match: "` + long + `"
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for tables_match too long")
	}
	low := strings.ToLower(err.Error())
	if !(strings.Contains(low, "length") || strings.Contains(low, "long") || strings.Contains(low, "256")) {
		t.Fatalf("error %q must mention length cap", err.Error())
	}
}

func TestParse_PatternRejectsBackreferences(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables_match: "(foo)\\1"
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for backreference in tables_match")
	}
	low := strings.ToLower(err.Error())
	if !strings.Contains(low, "backreference") {
		t.Fatalf("error %q must mention backreferences", err.Error())
	}
}

func TestParse_PatternInvalidRegex_Rejected(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables_match: "[unclosed"
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for invalid regex")
	}
}

func TestParse_ColumnsIncludeExclude_Both_Parsed(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            columns:
              include: [id, name]
              exclude: [ssn]
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if op.Columns == nil {
		t.Fatalf("Columns nil, want struct")
	}
	if got := op.Columns.Include; len(got) != 2 || got[0] != "id" || got[1] != "name" {
		t.Fatalf("Columns.Include = %v, want [id name]", got)
	}
	if got := op.Columns.Exclude; len(got) != 1 || got[0] != "ssn" {
		t.Fatalf("Columns.Exclude = %v, want [ssn]", got)
	}
}

func TestParse_RowFilter_CapturedVerbatim(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            row_filter: "tenant_id == $caller.tenant"
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if op.RowFilter != "tenant_id == $caller.tenant" {
		t.Fatalf("RowFilter = %q, want verbatim", op.RowFilter)
	}
}

func TestParse_FiltersRequired(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            filters_required: [account_id, tenant_id]
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if got := op.FiltersRequired; len(got) != 2 || got[0] != "account_id" || got[1] != "tenant_id" {
		t.Fatalf("FiltersRequired = %v, want [account_id tenant_id]", got)
	}
}

func TestParse_Constraints_List(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: write
            tables: [t]
            constraints:
              - "amount < 10000"
              - "currency in ('USD','EUR')"
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if len(op.Constraints) != 2 {
		t.Fatalf("len(Constraints) = %d, want 2", len(op.Constraints))
	}
	if op.Constraints[0] != "amount < 10000" || op.Constraints[1] != "currency in ('USD','EUR')" {
		t.Fatalf("Constraints = %v", op.Constraints)
	}
}

func TestParse_ApprovalRequired_List(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: write
            tables: [t]
            approval_required: ["amount > 1000"]
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if len(op.ApprovalRequired) != 1 || op.ApprovalRequired[0] != "amount > 1000" {
		t.Fatalf("ApprovalRequired = %v, want [amount > 1000]", op.ApprovalRequired)
	}
}

func TestParse_AuditRequired_BothFormats(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want bool
	}{
		{
			name: "yes",
			yaml: `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            audit_required: yes
`,
			want: true,
		},
		{
			name: "true",
			yaml: `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            audit_required: true
`,
			want: true,
		},
		{
			name: "no",
			yaml: `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            audit_required: no
`,
			want: false,
		},
		{
			name: "missing",
			yaml: `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
`,
			want: false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := mustParse(t, c.yaml)
			got := p.Agents["a"].Sources["s"].Operations[0].AuditRequired
			if got != c.want {
				t.Fatalf("AuditRequired = %v, want %v", got, c.want)
			}
		})
	}
}

func TestParse_RedactResponse(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            redact_response: [pii_ssn, pii_dob]
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if len(op.RedactResponse) != 2 || op.RedactResponse[0] != "pii_ssn" || op.RedactResponse[1] != "pii_dob" {
		t.Fatalf("RedactResponse = %v, want [pii_ssn pii_dob]", op.RedactResponse)
	}
}

func TestParse_CostCaps_PerRule(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            cost_caps:
              bigquery_bytes_per_day: 1000000000000
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if op.CostCaps == nil {
		t.Fatalf("CostCaps nil")
	}
	if op.CostCaps.BigQueryBytesPerDay != 1000000000000 {
		t.Fatalf("BigQueryBytesPerDay = %d, want 1e12", op.CostCaps.BigQueryBytesPerDay)
	}
}

func TestParse_CostCaps_PerRule_Snowflake(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
            cost_caps:
              snowflake_credits_per_day: 50
`
	p := mustParse(t, src)
	op := p.Agents["a"].Sources["s"].Operations[0]
	if op.CostCaps == nil {
		t.Fatalf("CostCaps nil")
	}
	if op.CostCaps.SnowflakeCreditsPerDay != 50.0 {
		t.Fatalf("SnowflakeCreditsPerDay = %v, want 50.0", op.CostCaps.SnowflakeCreditsPerDay)
	}
}

func TestParse_DenyAtRoleLevel(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
    deny:
      - source: legacy_mysql
        reason: "no PHI exfil"
      - source: secrets_vault
`
	p := mustParse(t, src)
	ap := p.Agents["a"]
	if len(ap.Deny) != 2 {
		t.Fatalf("len(Deny) = %d, want 2", len(ap.Deny))
	}
	if ap.Deny[0].Source != "legacy_mysql" || ap.Deny[0].Reason != "no PHI exfil" {
		t.Fatalf("Deny[0] = %+v", ap.Deny[0])
	}
	if ap.Deny[1].Source != "secrets_vault" || ap.Deny[1].Reason != "" {
		t.Fatalf("Deny[1] = %+v", ap.Deny[1])
	}
}

func TestParse_RateLimits_AtRoleLevel(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
    rate_limits:
      reads_per_min: 100
      writes_per_min: 10
      bytes_per_min: 100000000
`
	p := mustParse(t, src)
	ap := p.Agents["a"]
	if ap.RateLimits == nil {
		t.Fatalf("RateLimits nil")
	}
	if ap.RateLimits.ReadsPerMin != 100 {
		t.Fatalf("ReadsPerMin = %d, want 100", ap.RateLimits.ReadsPerMin)
	}
	if ap.RateLimits.WritesPerMin != 10 {
		t.Fatalf("WritesPerMin = %d, want 10", ap.RateLimits.WritesPerMin)
	}
	if ap.RateLimits.BytesPerMin != 100000000 {
		t.Fatalf("BytesPerMin = %d, want 1e8", ap.RateLimits.BytesPerMin)
	}
}

func TestParse_CostCaps_AtRoleLevel(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
    cost_caps:
      bigquery_bytes_per_day: 1000000000000
      snowflake_credits_per_day: 50
`
	p := mustParse(t, src)
	ap := p.Agents["a"]
	if ap.CostCaps == nil {
		t.Fatalf("CostCaps nil")
	}
	if ap.CostCaps.BigQueryBytesPerDay != 1000000000000 {
		t.Fatalf("BigQueryBytesPerDay = %d", ap.CostCaps.BigQueryBytesPerDay)
	}
	if ap.CostCaps.SnowflakeCreditsPerDay != 50.0 {
		t.Fatalf("SnowflakeCreditsPerDay = %v", ap.CostCaps.SnowflakeCreditsPerDay)
	}
}

func TestParse_AssignRuleIDs_Deterministic(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t1, t2]
            tables_exclude: [secret]
            columns:
              include: [id]
              exclude: [ssn]
            constraints: ["amount < 10"]
            approval_required: ["amount > 1000"]
            row_filter: "tenant == $caller.tenant"
            redact_response: [pii]
            audit_required: true
            cost_caps:
              bigquery_bytes_per_day: 100
              snowflake_credits_per_day: 5
`
	p1 := mustParse(t, src).AssignRuleIDs()
	p2 := mustParse(t, src).AssignRuleIDs()
	id1 := p1.Agents["a"].Sources["s"].Operations[0].ID
	id2 := p2.Agents["a"].Sources["s"].Operations[0].ID
	if id1 == "" || id2 == "" {
		t.Fatalf("rule ID empty after AssignRuleIDs (%q, %q)", id1, id2)
	}
	if id1 != id2 {
		t.Fatalf("rule IDs not deterministic: %q vs %q", id1, id2)
	}
}

func TestParse_AssignRuleIDs_Stable_AcrossWhitespaceChanges(t *testing.T) {
	srcA := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t1, t2]
            constraints: ["amount < 10"]
`
	srcB := `
schema_version: 1
agents:
    a:
        sources:
            s:
                operations:
                    -   verb: read
                        tables: [t1, t2]
                        constraints: ["amount < 10"]
`
	pA := mustParse(t, srcA).AssignRuleIDs()
	pB := mustParse(t, srcB).AssignRuleIDs()
	idA := pA.Agents["a"].Sources["s"].Operations[0].ID
	idB := pB.Agents["a"].Sources["s"].Operations[0].ID
	if idA == "" || idB == "" {
		t.Fatalf("rule ID empty")
	}
	if idA != idB {
		t.Fatalf("rule IDs not stable across whitespace: %q vs %q", idA, idB)
	}
}

func TestParse_Aliases_TopLevel(t *testing.T) {
	src := `
schema_version: 1
aliases:
  get_active_accounts: "SELECT * FROM accounts WHERE active = true"
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
`
	p := mustParse(t, src)
	got, ok := p.Aliases["get_active_accounts"]
	if !ok {
		t.Fatalf("alias get_active_accounts missing")
	}
	if got != "SELECT * FROM accounts WHERE active = true" {
		t.Fatalf("alias body = %q", got)
	}
}

func TestParse_Defaults_TopLevel_Merged_IntoEveryRole(t *testing.T) {
	src := `
schema_version: 1
defaults:
  audit:
    level: full
  rate_limits:
    reads_per_min: 50
  cost_caps:
    bigquery_bytes_per_day: 100
  notifications:
    on_deny: "webhook://default"
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
  b:
    sources:
      s:
        operations:
          - verb: write
            tables: [t]
    audit:
      level: metadata
`
	p := mustParse(t, src)
	aAudit := p.Agents["a"].Audit
	if aAudit == nil || aAudit.Level != AuditLevelFull {
		t.Fatalf("agent a Audit = %+v, want level=full from defaults", aAudit)
	}
	if p.Agents["a"].RateLimits == nil || p.Agents["a"].RateLimits.ReadsPerMin != 50 {
		t.Fatalf("agent a RateLimits = %+v, want ReadsPerMin=50 from defaults", p.Agents["a"].RateLimits)
	}
	if p.Agents["a"].CostCaps == nil || p.Agents["a"].CostCaps.BigQueryBytesPerDay != 100 {
		t.Fatalf("agent a CostCaps = %+v, want BigQueryBytesPerDay=100 from defaults", p.Agents["a"].CostCaps)
	}
	if p.Agents["a"].Notifications == nil || p.Agents["a"].Notifications.OnDeny != "webhook://default" {
		t.Fatalf("agent a Notifications = %+v, want OnDeny webhook://default from defaults", p.Agents["a"].Notifications)
	}
	bAudit := p.Agents["b"].Audit
	if bAudit == nil || bAudit.Level != AuditLevelMetadata {
		t.Fatalf("agent b Audit = %+v, want level=metadata (explicit override)", bAudit)
	}
}

func TestParse_RejectUnknownTopLevelKey(t *testing.T) {
	src := `
schema_version: 1
foo: bar
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for unknown top-level key")
	}
	if !strings.Contains(err.Error(), "foo") {
		t.Fatalf("error %q must mention unknown key foo", err.Error())
	}
}

func TestParse_RejectDuplicateAgent(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
  finance_agent:
    sources:
      s:
        operations:
          - verb: write
            tables: [t]
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for duplicate agent key")
	}
}

func TestParse_RejectUnknownVerb(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: nuke
            tables: [t]
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("want error for unknown verb")
	}
	low := strings.ToLower(err.Error())
	if !strings.Contains(low, "verb") {
		t.Fatalf("error %q must mention verb", err.Error())
	}
}

func TestParse_Notifications_Parsed(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
    notifications:
      on_deny: "webhook://x"
      on_approval_required: "console"
`
	p := mustParse(t, src)
	n := p.Agents["a"].Notifications
	if n == nil {
		t.Fatalf("Notifications nil")
	}
	if n.OnDeny != "webhook://x" {
		t.Fatalf("OnDeny = %q", n.OnDeny)
	}
	if n.OnApprovalRequired != "console" {
		t.Fatalf("OnApprovalRequired = %q", n.OnApprovalRequired)
	}
}

func TestParse_AuditLevel_Parsed(t *testing.T) {
	cases := []struct {
		yamlLevel string
		want      AuditLevel
	}{
		{"full", AuditLevelFull},
		{"metadata", AuditLevelMetadata},
		{"none", AuditLevelNone},
	}
	for _, c := range cases {
		t.Run(c.yamlLevel, func(t *testing.T) {
			src := `
schema_version: 1
agents:
  a:
    sources:
      s:
        operations:
          - verb: read
            tables: [t]
    audit:
      level: ` + c.yamlLevel + `
`
			p := mustParse(t, src)
			ac := p.Agents["a"].Audit
			if ac == nil || ac.Level != c.want {
				t.Fatalf("Audit.Level = %+v, want %q", ac, c.want)
			}
		})
	}
}

func TestParse_AssignRuleIDs_HashLengthAtLeast32Hex(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      ledger:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`
	p := mustParse(t, src)
	p = p.AssignRuleIDs()
	rule := p.Agents["finance_agent"].Sources["ledger"].Operations[0]
	parts := strings.Split(string(rule.ID), "_")
	if len(parts) < 5 {
		t.Fatalf("rule ID layout unexpected: %s", rule.ID)
	}
	hexPart := parts[len(parts)-1]
	if len(hexPart) < 32 {
		t.Fatalf("rule ID hash too short: %d hex chars (need ≥32 for audit-chain pinpointing); id=%s", len(hexPart), rule.ID)
	}
}

func TestParse_RejectUnknownFieldInsideOperationRule(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      ledger:
        operations:
          - verb: read
            schema: public
            tbles_match: "ledger_.*"
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatal("expected error for typo'd field 'tbles_match' inside operation rule")
	}
	if !strings.Contains(err.Error(), "tbles_match") {
		t.Fatalf("error should mention the offending field; got %v", err)
	}
}

func TestParse_RejectsBareScalarTables(t *testing.T) {
	src := `
schema_version: 1
agents:
  finance_agent:
    sources:
      ledger:
        operations:
          - verb: read
            schema: public
            tables: foo
`
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatal("expected error for bare scalar tables: foo")
	}
}

func TestParse_Source_Multiple_Operations(t *testing.T) {
	src := `
schema_version: 1
agents:
  a:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
          - verb: read
            tables: [ledger]
            row_filter: "tenant_id == $caller.tenant"
          - verb: write
            tables: [accounts]
            constraints: ["amount < 1000"]
`
	p := mustParse(t, src)
	ops := p.Agents["a"].Sources["bigquery_prod"].Operations
	if len(ops) != 3 {
		t.Fatalf("len(operations) = %d, want 3", len(ops))
	}
	if ops[0].Verb != VerbRead || ops[1].Verb != VerbRead || ops[2].Verb != VerbWrite {
		t.Fatalf("verbs = %v %v %v", ops[0].Verb, ops[1].Verb, ops[2].Verb)
	}
	if ops[1].RowFilter != "tenant_id == $caller.tenant" {
		t.Fatalf("ops[1].RowFilter = %q", ops[1].RowFilter)
	}
	if len(ops[2].Constraints) != 1 || ops[2].Constraints[0] != "amount < 1000" {
		t.Fatalf("ops[2].Constraints = %v", ops[2].Constraints)
	}
}
