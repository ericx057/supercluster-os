package policy

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestVerb_Valid(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		v    Verb
		want bool
	}{
		{"read", VerbRead, true},
		{"write", VerbWrite, true},
		{"delete", VerbDelete, true},
		{"introspect", VerbIntrospect, true},
		{"subscribe", VerbSubscribe, true},
		{"saga_step", VerbSagaStep, true},
		{"unknown_nuke", Verb("nuke"), false},
		{"empty", Verb(""), false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.v.Valid(); got != tc.want {
				t.Fatalf("Verb(%q).Valid() = %v, want %v", string(tc.v), got, tc.want)
			}
		})
	}
}

func TestOutcome_String(t *testing.T) {
	t.Parallel()
	cases := []struct {
		o    Outcome
		want string
	}{
		{OutcomeAllow, "ALLOW"},
		{OutcomeAllowWithRedaction, "ALLOW_WITH_REDACTION"},
		{OutcomeDeny, "DENY"},
		{OutcomeRateLimited, "RATE_LIMITED"},
		{OutcomeApprovalRequired, "APPROVAL_REQUIRED"},
		{Outcome(0), "UNSPECIFIED"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.o.String(); got != tc.want {
				t.Fatalf("Outcome(%d).String() = %q, want %q", int(tc.o), got, tc.want)
			}
		})
	}
}

func TestDecision_Allow_RuleIDsRecorded(t *testing.T) {
	t.Parallel()
	d := Decision{
		Outcome:   OutcomeAllow,
		RuleIDs:   []RuleID{"rule-allow-1"},
		PolicySHA: "abcdef0123456789",
	}
	if len(d.RuleIDs) == 0 {
		t.Fatalf("ALLOW decision must carry >=1 RuleID; got %v", d.RuleIDs)
	}
	fields := d.AuditFields()
	for _, key := range []string{"policy_sha", "outcome", "rule_ids"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("AuditFields() missing required key %q; got keys %v", key, mapKeys(fields))
		}
	}
}

func TestDecision_Deny_RuleIDsRecorded(t *testing.T) {
	t.Parallel()
	d := Decision{
		Outcome:   OutcomeDeny,
		Reason:    ReasonTenantDeny,
		RuleIDs:   []RuleID{"rule-deny-tenant-1"},
		PolicySHA: "0123456789abcdef",
	}
	if len(d.RuleIDs) == 0 {
		t.Fatalf("DENY decision must carry RuleIDs of deny rule that fired; got %v", d.RuleIDs)
	}
	fields := d.AuditFields()
	if _, ok := fields["rule_ids"]; !ok {
		t.Fatalf("AuditFields() must include rule_ids on DENY")
	}
}

func TestDecision_Sanitise_StripsRuleIDs(t *testing.T) {
	t.Parallel()
	orig := Decision{
		Outcome:       OutcomeAllowWithRedaction,
		Reason:        ReasonOutOfScope,
		RuleIDs:       []RuleID{"rule-x", "rule-y"},
		RedactColumns: []string{"ssn", "email"},
		RowFilter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue("42")}}},
		RetryAfter:    250 * time.Millisecond,
		ApprovalID:    "appr-123",
		PolicySHA:     "deadbeef",
		PolicyVersion: "v17",
	}
	clean := orig.Sanitise()

	if clean.RuleIDs != nil {
		t.Fatalf("Sanitise must nil RuleIDs; got %v", clean.RuleIDs)
	}
	if clean.RowFilter.Root.Op != core.FilterOpUnspecified {
		t.Fatalf("Sanitise must clear RowFilter; got %+v", clean.RowFilter)
	}
	if clean.RedactColumns != nil {
		t.Fatalf("Sanitise must nil RedactColumns; got %v", clean.RedactColumns)
	}
	if clean.Outcome != orig.Outcome {
		t.Fatalf("Sanitise must preserve Outcome; got %v want %v", clean.Outcome, orig.Outcome)
	}
	if clean.Reason != orig.Reason {
		t.Fatalf("Sanitise must preserve Reason; got %v want %v", clean.Reason, orig.Reason)
	}
	if clean.RetryAfter != orig.RetryAfter {
		t.Fatalf("Sanitise must preserve RetryAfter; got %v want %v", clean.RetryAfter, orig.RetryAfter)
	}
	if clean.ApprovalID != orig.ApprovalID {
		t.Fatalf("Sanitise must preserve ApprovalID; got %q want %q", clean.ApprovalID, orig.ApprovalID)
	}
	if clean.PolicySHA != orig.PolicySHA {
		t.Fatalf("Sanitise must preserve PolicySHA; got %q want %q", clean.PolicySHA, orig.PolicySHA)
	}
}

func TestDecision_Sanitise_DoesNotMutateOriginal(t *testing.T) {
	t.Parallel()
	orig := Decision{
		Outcome:       OutcomeAllow,
		RuleIDs:       []RuleID{"rule-a", "rule-b"},
		RedactColumns: []string{"email"},
		RowFilter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant", Values: []core.FilterValue{core.NewStringFilterValue("1")}}},
	}
	beforeLen := len(orig.RuleIDs)
	beforeRedact := len(orig.RedactColumns)
	beforeFilterOp := orig.RowFilter.Root.Op
	beforeFilterField := orig.RowFilter.Root.Field
	beforeFirst := orig.RuleIDs[0]

	_ = orig.Sanitise()

	if len(orig.RuleIDs) != beforeLen {
		t.Fatalf("Sanitise mutated original RuleIDs length: was %d now %d", beforeLen, len(orig.RuleIDs))
	}
	if orig.RuleIDs[0] != beforeFirst {
		t.Fatalf("Sanitise mutated original RuleIDs[0]: was %q now %q", beforeFirst, orig.RuleIDs[0])
	}
	if len(orig.RedactColumns) != beforeRedact {
		t.Fatalf("Sanitise mutated original RedactColumns length")
	}
	if orig.RowFilter.Root.Op != beforeFilterOp || orig.RowFilter.Root.Field != beforeFilterField {
		t.Fatalf("Sanitise mutated original RowFilter")
	}
}

func TestDecisionSanitise_ClearsTypedRowFilter(t *testing.T) {
	d := Decision{RowFilter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant_id"}}}
	d = d.Sanitise()
	if d.RowFilter.Root.Op != core.FilterOpUnspecified {
		t.Fatal("Sanitise did not clear RowFilter; the agent must never see it")
	}
}

func TestDenyReason_Valid(t *testing.T) {
	t.Parallel()
	known := []DenyReason{
		ReasonTenantDeny,
		ReasonRoleDeny,
		ReasonOutOfScope,
		ReasonConstraintViolation,
		ReasonMissingRequiredFilter,
		ReasonCostCapExceeded,
		ReasonPolicyTimeout,
		ReasonPolicySHAMismatch,
		ReasonApprovalUnavailable,
		ReasonPolicyEvalError,
		ReasonApprovalTimeout,
	}
	for _, r := range known {
		r := r
		t.Run(string(r), func(t *testing.T) {
			t.Parallel()
			if !r.Valid() {
				t.Fatalf("DenyReason(%q).Valid() = false, want true", string(r))
			}
		})
	}
	if DenyReason("UNKNOWN_BAD").Valid() {
		t.Fatalf("DenyReason(\"UNKNOWN_BAD\").Valid() = true, want false")
	}
	if DenyReason("").Valid() {
		t.Fatalf("DenyReason(\"\").Valid() = true, want false")
	}
}

func TestOperation_ShapeHash_Stable(t *testing.T) {
	t.Parallel()
	hexRe := regexp.MustCompile(`^[0-9a-f]{64}$`)

	a := Operation{
		Verb:    VerbRead,
		Source:  "mysql",
		Schema:  "shop",
		Table:   "orders",
		Columns: []string{"id", "amount", "tenant_id"},
		Filters: map[string]string{"tenant_id": "42", "status": "open"},
	}
	b := Operation{
		Verb:    VerbRead,
		Source:  "mysql",
		Schema:  "shop",
		Table:   "orders",
		Columns: []string{"tenant_id", "amount", "id"},
		Filters: map[string]string{"status": "open", "tenant_id": "42"},
	}
	ha, hb := a.ShapeHash(), b.ShapeHash()
	if ha != hb {
		t.Fatalf("ShapeHash must be order-independent: a=%s b=%s", ha, hb)
	}
	if !hexRe.MatchString(ha) {
		t.Fatalf("ShapeHash must be 64-char lowercase hex; got %q", ha)
	}
}

func TestOperation_ShapeHash_ChangesOnContentChange(t *testing.T) {
	t.Parallel()
	base := Operation{
		Verb:       VerbRead,
		Source:     "mysql",
		Schema:     "shop",
		Table:      "orders",
		Columns:    []string{"id"},
		Filters:    map[string]string{"tenant_id": "1"},
		EstBytes:   100,
		EstCredits: 1.5,
	}
	baseH := base.ShapeHash()

	mutations := []struct {
		name string
		mut  func(op *Operation)
	}{
		{"verb", func(op *Operation) { op.Verb = VerbWrite }},
		{"source", func(op *Operation) { op.Source = "mongo" }},
		{"schema", func(op *Operation) { op.Schema = "warehouse" }},
		{"table", func(op *Operation) { op.Table = "invoices" }},
		{"column_added", func(op *Operation) { op.Columns = []string{"id", "amount"} }},
		{"column_renamed", func(op *Operation) { op.Columns = []string{"oid"} }},
		{"filter_key", func(op *Operation) { op.Filters = map[string]string{"region": "us"} }},
		{"filter_value", func(op *Operation) { op.Filters = map[string]string{"tenant_id": "2"} }},
		{"est_bytes", func(op *Operation) { op.EstBytes = 999 }},
		{"est_credits", func(op *Operation) { op.EstCredits = 9.5 }},
	}
	for _, m := range mutations {
		m := m
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			cp := base
			cp.Columns = append([]string(nil), base.Columns...)
			cp.Filters = make(map[string]string, len(base.Filters))
			for k, v := range base.Filters {
				cp.Filters[k] = v
			}
			m.mut(&cp)
			if cp.ShapeHash() == baseH {
				t.Fatalf("ShapeHash must change when %s changes", m.name)
			}
		})
	}
}

func TestCaller_Clone_DefensiveCopy(t *testing.T) {
	t.Parallel()
	orig := Caller{
		AgentID:     "agent-1",
		Role:        "analyst",
		TenantID:    "tenant-42",
		Region:      "us-east-1",
		Attestation: "tpm-quote",
		IssuedBy:    "sts.example",
	}
	clone := orig.Clone()
	if clone != orig {
		t.Fatalf("Clone must equal original; got %+v want %+v", clone, orig)
	}
	clone.AgentID = "tampered"
	if orig.AgentID == "tampered" {
		t.Fatalf("Mutating clone leaked into original")
	}
}

func TestRuleID_StringForm(t *testing.T) {
	t.Parallel()
	var r RuleID = "rule-x"
	if string(r) != "rule-x" {
		t.Fatalf("RuleID string conversion failed: got %q", string(r))
	}
	joined := string(r) + ":suffix"
	if joined != "rule-x:suffix" {
		t.Fatalf("RuleID concat failed: got %q", joined)
	}
	if r != RuleID("rule-x") {
		t.Fatalf("RuleID equality failed")
	}
	m := map[RuleID]int{r: 1}
	if m[r] != 1 {
		t.Fatalf("RuleID map key failed")
	}
}

func TestDecision_AuditFields_ContainsAllSecrets_FullForm_Only_BeforeSanitise(t *testing.T) {
	t.Parallel()
	d := Decision{
		Outcome:       OutcomeAllowWithRedaction,
		Reason:        ReasonOutOfScope,
		RuleIDs:       []RuleID{"rule-1"},
		RowFilter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant", Values: []core.FilterValue{core.NewStringFilterValue("1")}}},
		RedactColumns: []string{"ssn"},
		PolicySHA:     "deadbeef",
	}
	full := d.AuditFields()
	if _, ok := full["rule_ids"]; !ok {
		t.Fatalf("pre-sanitise AuditFields must include rule_ids")
	}
	rf, ok := full["row_filter"].(string)
	if !ok || rf == "" || !strings.Contains(rf, `"field":"tenant"`) {
		t.Fatalf("pre-sanitise AuditFields must include row_filter naming the filtered field; got %v", full["row_filter"])
	}

	clean := d.Sanitise().AuditFields()
	if rids, ok := clean["rule_ids"]; ok {
		if s, isSlice := rids.([]RuleID); isSlice && len(s) > 0 {
			t.Fatalf("post-sanitise AuditFields must not expose rule_ids; got %v", s)
		}
	}
	if crf, ok := clean["row_filter"].(string); ok && strings.Contains(crf, "tenant") {
		t.Fatalf("post-sanitise AuditFields must not expose row_filter contents; got %v", crf)
	}
	if rc, ok := clean["redact_columns"]; ok {
		if s, isSlice := rc.([]string); isSlice && len(s) > 0 {
			t.Fatalf("post-sanitise AuditFields must not expose redact_columns; got %v", s)
		}
	}
}

func mapKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestOperation_ShapeHash_NoCollision_WithDelimiterChars(t *testing.T) {
	base := Operation{Verb: VerbRead, Source: "db", Schema: "s", Table: "t"}
	a := base
	a.Filters = map[string]string{"a:b": "c"}
	b := base
	b.Filters = map[string]string{"a": "b:c"}
	if a.ShapeHash() == b.ShapeHash() {
		t.Fatal("distinct filters with delimiter characters must not collide")
	}
	c := base
	c.Filters = map[string]string{"k1": "v1,v2", "k2": "v3"}
	d := base
	d.Filters = map[string]string{"k1": "v1", "k2": "v3,v2"}
	if c.ShapeHash() == d.ShapeHash() {
		t.Fatal("distinct filters with comma in values must not collide")
	}
	e := base
	e.Row = map[string]string{"x:y": "z"}
	f := base
	f.Row = map[string]string{"x": "y:z"}
	if e.ShapeHash() == f.ShapeHash() {
		t.Fatal("distinct row maps with delimiter characters must not collide")
	}
}

func TestDecision_AuditFields_DefensiveCopy(t *testing.T) {
	d := Decision{
		Outcome:       OutcomeAllow,
		RuleIDs:       []RuleID{"rule_a", "rule_b"},
		RedactColumns: []string{"ssn", "dob"},
	}
	fields := d.AuditFields()

	got := fields["rule_ids"].([]RuleID)
	if len(got) != 2 || got[0] != "rule_a" {
		t.Fatalf("rule_ids not propagated: %v", got)
	}
	d.RuleIDs[0] = "MUTATED"
	if got[0] != "rule_a" {
		t.Fatalf("AuditFields rule_ids aliases receiver slice (got %q after mutation); audit integrity broken", got[0])
	}
	redact := fields["redact_columns"].([]string)
	d.RedactColumns[0] = "MUTATED"
	if redact[0] != "ssn" {
		t.Fatalf("AuditFields redact_columns aliases receiver slice; audit integrity broken")
	}
}

func TestShapeHashCoversAggregateAxis(t *testing.T) {
	rowLevel := Operation{
		Verb:    VerbRead,
		Source:  "warehouse",
		Table:   "users",
		Columns: []string{"age"},
	}
	aggregate := rowLevel
	aggregate.Aggregate = &Aggregation{
		GroupBy:          []string{"city"},
		Funcs:            []string{"avg"},
		MinGroupEstimate: 500,
	}

	if rowLevel.ShapeHash() == aggregate.ShapeHash() {
		t.Fatal("row-level and aggregate operations share a ShapeHash")
	}

	other := aggregate
	other.Aggregate = &Aggregation{
		GroupBy:          []string{"city"},
		Funcs:            []string{"avg"},
		MinGroupEstimate: 3,
	}
	if aggregate.ShapeHash() != other.ShapeHash() {
		t.Fatal("MinGroupEstimate changed the ShapeHash; the planner estimate must not key the cache")
	}

	reordered := aggregate
	reordered.Aggregate = &Aggregation{
		GroupBy:          []string{"city", "state"},
		Funcs:            []string{"avg", "count"},
		MinGroupEstimate: 500,
	}
	shuffled := aggregate
	shuffled.Aggregate = &Aggregation{
		GroupBy:          []string{"state", "city"},
		Funcs:            []string{"count", "avg"},
		MinGroupEstimate: 500,
	}
	if reordered.ShapeHash() != shuffled.ShapeHash() {
		t.Fatal("grouping-dimension order changed the ShapeHash; the encoding must be order-independent")
	}

	widened := aggregate
	widened.Aggregate = &Aggregation{
		GroupBy:          []string{"city", "zip"},
		Funcs:            []string{"avg"},
		MinGroupEstimate: 500,
	}
	if aggregate.ShapeHash() == widened.ShapeHash() {
		t.Fatal("a wider grouping dimension set collided with a narrower one")
	}
}

func TestDecision_AuditFields_KeysAlwaysPresent_AfterSanitise(t *testing.T) {
	d := Decision{
		Outcome:       OutcomeAllow,
		RuleIDs:       []RuleID{"rule_a"},
		RedactColumns: []string{"ssn"},
		RowFilter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue("acme")}}},
	}
	fields := d.Sanitise().AuditFields()

	if _, ok := fields["rule_ids"]; !ok {
		t.Fatal("audit schema requires rule_ids key even after sanitise")
	}
	if _, ok := fields["redact_columns"]; !ok {
		t.Fatal("audit schema requires redact_columns key even after sanitise")
	}
	if _, ok := fields["row_filter"]; !ok {
		t.Fatal("audit schema requires row_filter key even after sanitise")
	}
	if rids, ok := fields["rule_ids"].([]RuleID); !ok || len(rids) != 0 {
		t.Fatalf("post-sanitise rule_ids must be empty []RuleID, got %#v", fields["rule_ids"])
	}
	if cols, ok := fields["redact_columns"].([]string); !ok || len(cols) != 0 {
		t.Fatalf("post-sanitise redact_columns must be empty []string, got %#v", fields["redact_columns"])
	}
	if rf, ok := fields["row_filter"].(string); !ok || strings.Contains(rf, "tenant_id") {
		t.Fatalf("post-sanitise row_filter must not contain the filtered field name, got %#v", fields["row_filter"])
	}
}
