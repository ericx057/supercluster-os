package policy

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

const includeOnlyYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      hr_db:
        operations:
          - verb: read
            tables: [employees]
            columns:
              include: [name]
`

const excludeOnlyYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      hr_db:
        operations:
          - verb: read
            tables: [employees]
            columns:
              exclude: [salary, home_city]
`

const redactOnlyYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      hr_db:
        operations:
          - verb: read
            tables: [employees]
            redact_response: [salary]
`

const twoIncludeYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      hr_db:
        operations:
          - verb: read
            tables: [employees]
            columns:
              include: [name]
          - verb: read
            tables_match: "^emp.*$"
            columns:
              include: [name, salary]
`

func colCaller() Caller { return Caller{AgentID: "agent-1", Role: "analyst", TenantID: "acme"} }

func colRead(cols ...string) Operation {
	return Operation{Verb: VerbRead, Source: "hr_db", Table: "employees", Columns: cols}
}

func TestColumnScope_Outcomes(t *testing.T) {
	cases := []struct {
		name   string
		yaml   string
		op     Operation
		want   Outcome
		reason DenyReason
	}{
		{"include: in-scope column is a plain allow", includeOnlyYAML, colRead("name"), OutcomeAllow, ""},
		{"include: out-of-scope column is withheld", includeOnlyYAML, colRead("name", "salary"), OutcomeAllowWithRedaction, ""},
		{"include: only out-of-scope columns is refused", includeOnlyYAML, colRead("salary"), OutcomeDeny, ReasonOutOfScope},
		{"include: no projection cannot be scoped, refused", includeOnlyYAML, colRead(), OutcomeDeny, ReasonOutOfScope},
		{"include: column match ignores case", includeOnlyYAML, colRead("Name"), OutcomeAllow, ""},
		{"exclude: only withheld columns is refused", excludeOnlyYAML, colRead("salary", "home_city"), OutcomeDeny, ReasonOutOfScope},
		{"exclude: mixed request keeps the allowed column", excludeOnlyYAML, colRead("name", "salary"), OutcomeAllowWithRedaction, ""},
		{"exclude: no projection still allows with redaction", excludeOnlyYAML, colRead(), OutcomeAllowWithRedaction, ""},
		{"redact_response: mixed request is allow with redaction", redactOnlyYAML, colRead("name", "salary"), OutcomeAllowWithRedaction, ""},
		{"redact_response: no projection is allow with redaction", redactOnlyYAML, colRead(), OutcomeAllowWithRedaction, ""},
		{"redact_response: only redacted columns is refused", redactOnlyYAML, colRead("salary"), OutcomeDeny, ReasonOutOfScope},
		{"two includes intersect", twoIncludeYAML, colRead("salary"), OutcomeDeny, ReasonOutOfScope},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := newTestEngine(t, tc.yaml, "v1")
			d, err := eng.Evaluate(context.Background(), tc.op, colCaller())
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if d.Outcome != tc.want || d.Reason != tc.reason {
				t.Fatalf("got (%v, %q), want (%v, %q)", d.Outcome, d.Reason, tc.want, tc.reason)
			}
		})
	}
}

func TestColumnScope_DirectivesCarryOutOfIncludeColumns(t *testing.T) {
	eng := newTestEngine(t, includeOnlyYAML, "v1")
	svc, err := NewService(WithServiceEngine(eng), WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	resolved, ok, err := ResolveActiveDirectives(svc, colCaller(), colRead("name", "salary", "home_city"))
	if err != nil || !ok {
		t.Fatalf("ResolveActiveDirectives: ok=%v err=%v", ok, err)
	}
	if want := []string{"home_city", "salary"}; !reflect.DeepEqual(resolved.ColumnExclude, want) {
		t.Fatalf("ColumnExclude = %v, want %v", resolved.ColumnExclude, want)
	}
}

func TestColumnScope_WritesUnaffected(t *testing.T) {
	const yaml = `
schema_version: 1
agents:
  analyst:
    sources:
      hr_db:
        operations:
          - verb: write
            tables: [employees]
            columns:
              exclude: [salary]
`
	eng := newTestEngine(t, yaml, "v1")
	op := Operation{Verb: VerbWrite, Source: "hr_db", Table: "employees", Columns: []string{"salary"}}
	d, err := eng.Evaluate(context.Background(), op, colCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome == OutcomeDeny {
		t.Fatalf("write outcome = DENY (%q); column scope must only shape reads", d.Reason)
	}
}

func TestColumnScope_UnresolvedProjectionUnderColumnRule(t *testing.T) {
	const rule = `
schema_version: 1
agents:
  analyst:
    sources:
      hr_db:
        operations:
          - verb: read
            tables: [employees]
            %s:
              - "%s"
`
	cases := []struct {
		name, field, expr string
		op                Operation
		want              Outcome
	}{
		{"approval over columns, no projection", "approval_required", "'salary' in op.columns", colRead(), OutcomeDeny},
		{"constraint over columns, no projection", "constraints", "!('salary' in op.columns)", colRead(), OutcomeDeny},
		{"approval over columns, resolved projection", "approval_required", "'salary' in op.columns", colRead("name"), OutcomeAllow},
		{"approval not over columns, no projection", "approval_required", "caller.region == 'eu'", colRead(), OutcomeAllow},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := newTestEngine(t, fmt.Sprintf(rule, tc.field, tc.expr), "v1")
			d, err := eng.Evaluate(context.Background(), tc.op, colCaller())
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if d.Outcome != tc.want {
				t.Fatalf("got (%v, %q), want %v", d.Outcome, d.Reason, tc.want)
			}
			if tc.want == OutcomeDeny && d.Reason != ReasonOutOfScope {
				t.Fatalf("reason = %q, want %q", d.Reason, ReasonOutOfScope)
			}
		})
	}
}
