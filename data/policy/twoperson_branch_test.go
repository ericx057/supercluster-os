package policy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTwoPersonBranch_RecordSecondSign_NilState(t *testing.T) {
	err := RecordSecondSign(context.Background(), nil, "bob@op", time.Now(), nil)
	if err == nil {
		t.Fatalf("RecordSecondSign with nil state must error")
	}
}

func TestTwoPersonBranch_RecordSecondSign_EmptyOperator(t *testing.T) {
	state := NewSignoffState("acme", "finance_agent", "abc", "alice@op", time.Now())
	err := RecordSecondSign(context.Background(), state, "", time.Now(), nil)
	if err == nil {
		t.Fatalf("RecordSecondSign with empty operator must error")
	}
}

func TestTwoPersonBranch_RecordSecondSign_SinkError_Wraps(t *testing.T) {
	now := time.Now()
	state := NewSignoffState("acme", "finance_agent", "abc", "alice@op", now)
	sink := &errorSignoffSink{err: errors.New("sink down")}
	err := RecordSecondSign(context.Background(), state, "bob@op", now.Add(5*time.Minute), sink)
	if err == nil {
		t.Fatalf("RecordSecondSign must surface sink error")
	}
}

func TestTwoPersonBranch_RecordSecondSign_NilSink_Completes(t *testing.T) {
	now := time.Now()
	state := NewSignoffState("acme", "finance_agent", "abc", "alice@op", now)
	if err := RecordSecondSign(context.Background(), state, "bob@op", now.Add(5*time.Minute), nil); err != nil {
		t.Fatalf("RecordSecondSign: %v", err)
	}
	if state.State != "complete" {
		t.Fatalf("state = %q, want complete", state.State)
	}
}

func TestTwoPersonBranch_RequireTwoPerson_NilBundle(t *testing.T) {
	if RequireTwoPerson(nil, newFakeTagResolver(nil)) {
		t.Fatalf("RequireTwoPerson(nil, _) must return false")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_NilResolver(t *testing.T) {
	pol := mustParse(t, restrictedPolicyYAML).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(restrictedPolicyYAML), "v1")
	if RequireTwoPerson(b, nil) {
		t.Fatalf("RequireTwoPerson(_, nil) must return false")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_BlankSchema_Skipped(t *testing.T) {
	const yaml = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            columns:
              include: [ssn]
`
	pol := mustParse(t, yaml).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	resolver := newFakeTagResolver(map[string]string{
		".accounts.ssn": RestrictedTag,
	})
	if RequireTwoPerson(b, resolver) {
		t.Fatalf("blank schema must short-circuit; got true")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_ExcludeColumn_Matches(t *testing.T) {
	const yaml = `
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
              exclude: [ssn]
`
	pol := mustParse(t, yaml).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.accounts.ssn": RestrictedTag,
	})
	if !RequireTwoPerson(b, resolver) {
		t.Fatalf("RESTRICTED in Exclude must trigger two-person")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_RedactResponseColumn_Matches(t *testing.T) {
	const yaml = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            redact_response: [ssn]
`
	pol := mustParse(t, yaml).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.accounts.ssn": RestrictedTag,
	})
	if !RequireTwoPerson(b, resolver) {
		t.Fatalf("RESTRICTED in RedactResponse must trigger two-person")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_FiltersRequiredColumn_Matches(t *testing.T) {
	const yaml = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            filters_required: [ssn_hash]
`
	pol := mustParse(t, yaml).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.accounts.ssn_hash": RestrictedTag,
	})
	if !RequireTwoPerson(b, resolver) {
		t.Fatalf("RESTRICTED in FiltersRequired must trigger two-person")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_CaseInsensitiveTag(t *testing.T) {
	pol := mustParse(t, restrictedPolicyYAML).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(restrictedPolicyYAML), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.customers.ssn": "restricted",
	})
	if !RequireTwoPerson(b, resolver) {
		t.Fatalf("lower-case 'restricted' must match RestrictedTag")
	}
}

func TestTwoPersonBranch_RequireTwoPerson_NoTables_NoMatch(t *testing.T) {
	const yaml = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables_match: "^acc_.*"
            columns:
              include: [ssn]
`
	pol := mustParse(t, yaml).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.accounts.ssn": RestrictedTag,
	})
	if RequireTwoPerson(b, resolver) {
		t.Fatalf("pattern-only rule must NOT trigger two-person")
	}
}

type errorSignoffSink struct{ err error }

func (e *errorSignoffSink) OnSignoffCompleted(_ context.Context, _ SignoffCompletedEvent) error {
	return e.err
}
