package policy

import (
	"testing"
)

func TestValidate_WildcardShadow_Regex(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables_match: "^acc.*$"
          - verb: read
            schema: public
            tables: [accounts]
`)
	p := mustParse(t, string(raw))
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	if findIssue(issues, "shadow") == nil {
		t.Fatalf("want shadow warning, got %+v", issues)
	}
}

func TestValidate_ExplicitListShadowsExplicitSubset(t *testing.T) {
	raw := []byte(`
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts, ledger]
          - verb: read
            schema: public
            tables: [accounts]
`)
	p := mustParse(t, string(raw))
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	if findIssue(issues, "shadow") == nil {
		t.Fatalf("want shadow warning, got %+v", issues)
	}
}

func TestValidate_NoShadow_DifferentVerbs(t *testing.T) {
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
          - verb: write
            schema: public
            tables: [accounts]
`)
	p := mustParse(t, string(raw))
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	if findIssue(issues, "shadow") != nil {
		t.Fatalf("unexpected shadow warning, got %+v", issues)
	}
}

func TestValidate_RowFilterCEL_Error(t *testing.T) {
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
            row_filter: "(("
`)
	p := mustParse(t, string(raw))
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	if findIssue(issues, "row_filter") == nil && findIssue(issues, "cel") == nil {
		t.Fatalf("want row_filter CEL error, got %+v", issues)
	}
}

func TestValidate_ApprovalRequiredCEL_Error(t *testing.T) {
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
            approval_required:
              - "(("
`)
	p := mustParse(t, string(raw))
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	if findIssue(issues, "approval_required") == nil && findIssue(issues, "cel") == nil {
		t.Fatalf("want approval_required CEL error, got %+v", issues)
	}
}

func TestValidate_WildcardColumnCheck(t *testing.T) {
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
            columns:
              include: [no_such_col]
`)
	p := mustParse(t, string(raw))
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	if findIssue(issues, "no_such_col") == nil {
		t.Fatalf("want column-missing error for wildcard tables, got %+v", issues)
	}
}

func TestValidate_NoEnv_StillRunsRefChecks(t *testing.T) {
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
	issues := Validate(raw, p, newRichCatalog(), nil)
	if findIssue(issues, "nonexistent") == nil {
		t.Fatalf("want missing-table error with nil env, got %+v", issues)
	}
}

func TestValidate_PathHelpers_NotFound(t *testing.T) {
	loc := newLocator([]byte(`a: 1`))
	l, c := loc.at("missing.path")
	if l != 0 || c != 0 {
		t.Fatalf("expected (0,0) for missing path, got (%d,%d)", l, c)
	}
	l, c = loc.at("a[0]")
	if l != 0 || c != 0 {
		t.Fatalf("expected (0,0) for non-sequence index, got (%d,%d)", l, c)
	}
}

func TestValidate_PathHelpers_OutOfRange(t *testing.T) {
	loc := newLocator([]byte("items:\n  - a\n  - b\n"))
	l, c := loc.at("items[5]")
	if l != 0 || c != 0 {
		t.Fatalf("expected (0,0) for out-of-range index, got (%d,%d)", l, c)
	}
}

func TestValidate_Locator_BrokenYAML(t *testing.T) {
	loc := newLocator([]byte("\t- bad"))
	l, c := loc.at("anything")
	if l != 0 || c != 0 {
		t.Fatalf("expected (0,0) for broken YAML, got (%d,%d)", l, c)
	}
}

func TestValidate_TypeCheck_BadRegexInRule(t *testing.T) {
	broader := OperationRule{Verb: VerbRead, TablesMatch: "[invalid"}
	narrower := OperationRule{Verb: VerbRead, Tables: []string{"x"}}
	if shadows(broader, narrower) {
		t.Fatalf("invalid regex must not shadow")
	}
}

func TestValidate_ColumnsAndWildcard(t *testing.T) {
	op := OperationRule{
		Verb:     VerbRead,
		Schema:   "public",
		Tables:   []string{"accounts"},
		Wildcard: true,
		Columns:  &ColumnScope{Include: []string{"id"}},
	}
	p := Policy{
		SchemaVersion: 1,
		Agents: map[string]AgentPolicy{
			"a": {Sources: map[string]SourcePolicy{
				"src": {Operations: []OperationRule{op}},
			}},
		},
	}
	raw := []byte("schema_version: 1\n")
	issues := Validate(raw, p, newRichCatalog(), newEnvForValidator(t))
	for _, is := range issues {
		if is.Level == LevelError {
			t.Fatalf("unexpected error: %+v", is)
		}
	}
}

func TestValidate_TypeCheckHelper_SkipsNonSimple(t *testing.T) {
	expr := "amount < 10000 && tag == 'foo'"
	var issues []ValidationIssue
	typeCheckConstraint(expr, "public", []string{"accounts"}, false, []string{"accounts"}, newRichCatalog(), "p", 1, 1, &issues)
	if len(issues) != 0 {
		t.Fatalf("expected no issues for multi-clause expr, got %+v", issues)
	}
}

func TestValidate_TypeCheckHelper_NoMatchingColumn(t *testing.T) {
	expr := "missing_col < 10"
	var issues []ValidationIssue
	typeCheckConstraint(expr, "public", []string{"accounts"}, false, []string{"accounts"}, newRichCatalog(), "p", 1, 1, &issues)
	if len(issues) != 0 {
		t.Fatalf("expected no issues for unknown column, got %+v", issues)
	}
}

func TestValidate_TypeCheckHelper_NonNumericLiteral(t *testing.T) {
	expr := "amount < \"hello\""
	var issues []ValidationIssue
	typeCheckConstraint(expr, "public", []string{"accounts"}, false, []string{"accounts"}, newRichCatalog(), "p", 1, 1, &issues)
	if len(issues) != 0 {
		t.Fatalf("expected no issues for non-numeric literal, got %+v", issues)
	}
}
