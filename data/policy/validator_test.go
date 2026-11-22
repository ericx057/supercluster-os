package policy

import (
	"strings"
	"testing"
)

type stubCatalog struct {
	tables  map[string][]string
	columns map[string]map[string]map[string]string
}

func (s *stubCatalog) Tables(schema string) []string {
	cp := append([]string(nil), s.tables[schema]...)
	return cp
}

func (s *stubCatalog) ColumnType(schema, table, column string) (string, bool) {
	t, ok := s.columns[schema][table][column]
	return t, ok
}

func newRichCatalog() *stubCatalog {
	return &stubCatalog{
		tables: map[string][]string{
			"public": {"accounts", "ledger", "audit"},
		},
		columns: map[string]map[string]map[string]string{
			"public": {
				"accounts": {
					"id":     "int",
					"amount": "numeric",
					"name":   "text",
				},
				"ledger": {
					"id":     "int",
					"txn_id": "text",
				},
				"audit": {
					"id":    "int",
					"actor": "text",
				},
			},
		},
	}
}

func newEnvForValidator(t *testing.T) *CELEnvironment {
	t.Helper()
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	return env
}

func findIssue(issues []ValidationIssue, substr string) *ValidationIssue {
	for i := range issues {
		if strings.Contains(strings.ToLower(issues[i].Message), strings.ToLower(substr)) {
			return &issues[i]
		}
	}
	return nil
}

func TestValidate_KnownSchemaRef_OK(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            columns:
              include: [id, amount]
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	for _, is := range issues {
		if is.Level == LevelError {
			t.Fatalf("unexpected Error issue: %+v", is)
		}
	}
}

func TestValidate_UnknownTable_Fails_WithLineNumber(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [nonexistent]
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	got := findIssue(issues, "nonexistent")
	if got == nil {
		t.Fatalf("want issue mentioning 'nonexistent', got %d issues: %+v", len(issues), issues)
	}
	if got.Level != LevelError {
		t.Fatalf("Level = %q, want %q", got.Level, LevelError)
	}
	if got.Line <= 0 {
		t.Fatalf("Line = %d, want > 0", got.Line)
	}
}

func TestValidate_UnknownColumn_Fails(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            columns:
              include: [no_such_col]
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	got := findIssue(issues, "no_such_col")
	if got == nil {
		t.Fatalf("want issue mentioning 'no_such_col', got %d issues: %+v", len(issues), issues)
	}
	if got.Level != LevelError {
		t.Fatalf("Level = %q, want %q", got.Level, LevelError)
	}
}

func TestValidate_ConstraintTypeCheck_NumericOnNumeric_OK(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            constraints:
              - "amount < 10000"
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	for _, is := range issues {
		if is.Level == LevelError {
			t.Fatalf("unexpected Error issue on numeric constraint: %+v", is)
		}
	}
}

func TestValidate_ConstraintTypeCheck_NumericOnString_Fails(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            constraints:
              - "name < 10000"
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	got := findIssue(issues, "name")
	if got == nil {
		got = findIssue(issues, "type")
	}
	if got == nil {
		t.Fatalf("want issue mentioning column 'name' or type mismatch, got %d issues: %+v", len(issues), issues)
	}
	if got.Level != LevelError {
		t.Fatalf("Level = %q, want %q", got.Level, LevelError)
	}
}

func TestValidate_ShadowRule_Flagged(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: "*"
          - verb: read
            schema: public
            tables: [accounts]
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	got := findIssue(issues, "shadow")
	if got == nil {
		t.Fatalf("want a 'shadow' warning, got %d issues: %+v", len(issues), issues)
	}
	if got.Level != LevelWarning {
		t.Fatalf("Level = %q, want %q", got.Level, LevelWarning)
	}
}

func TestValidate_OverlappingAllowDeny_Flagged(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: bigquery_prod
        reason: blocked
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	got := findIssue(issues, "deny")
	if got == nil {
		t.Fatalf("want an issue about deny/allow overlap, got %d issues: %+v", len(issues), issues)
	}
	if got.Level != LevelInfo {
		t.Fatalf("Level = %q, want %q", got.Level, LevelInfo)
	}
}

func TestValidate_CELSyntax_BubblesError(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            constraints:
              - "((invalid"
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	issues := Validate(raw, p, newRichCatalog(), env)
	got := findIssue(issues, "cel")
	if got == nil {
		got = findIssue(issues, "compile")
	}
	if got == nil {
		got = findIssue(issues, "invalid")
	}
	if got == nil {
		t.Fatalf("want CEL compile error, got %d issues: %+v", len(issues), issues)
	}
	if got.Level != LevelError {
		t.Fatalf("Level = %q, want %q", got.Level, LevelError)
	}
}

func TestValidate_NilSchemaCatalog_ReturnsErrorIssue(t *testing.T) {
	raw := []byte(`schema_version: 1
agents:
  finance_agent:
    sources:
      ledger:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`)
	p := mustParse(t, string(raw))
	env := newEnvForValidator(t)
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Validate with nil SchemaCatalog panicked: %v", r)
		}
	}()
	issues := Validate(raw, p, nil, env)
	if len(issues) != 1 {
		t.Fatalf("want 1 issue, got %d: %+v", len(issues), issues)
	}
	if issues[0].Level != LevelError {
		t.Fatalf("Level = %q, want %q", issues[0].Level, LevelError)
	}
	if !strings.Contains(issues[0].Message, "nil") {
		t.Fatalf("Message should mention nil catalog: %q", issues[0].Message)
	}
}
