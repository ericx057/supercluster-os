package policy

import (
	"errors"
	"strings"
	"testing"
)

func TestResolveAllowSetErrorLeaksNoPredicate(t *testing.T) {
	const (
		column  = "salary"
		operand = "250000"
		ruleID  = "comp-band-restriction"
	)
	bad := OperationRule{
		ID:        RuleID(ruleID),
		Verb:      VerbRead,
		Wildcard:  true,
		RowFilter: "size(row['" + column + "']) > " + operand,
	}
	_, err := ResolveAllowSet([]Match{{Rule: bad, Source: "pg", Specificity: 1}}, Caller{})
	if err == nil {
		t.Fatal("ResolveAllowSet accepted an uncompilable row_filter; must fail closed")
	}

	msg := err.Error()
	for _, secret := range []struct{ what, value string }{
		{"the filtered column", column},
		{"the literal operand", operand},
		{"the rule id", ruleID},
		{"the whole expression", bad.RowFilter},
	} {
		if strings.Contains(msg, secret.value) {
			t.Errorf("resolve error names %s (%q); every adapter copies this string into an "+
				"agent-visible core.Error.Message.\n  got: %s", secret.what, secret.value, msg)
		}
	}
}

func TestRowFilterSubsetErrorKeepsOperatorDetail(t *testing.T) {
	const expr = "size(row['salary']) > 250000"
	err := RowFilterSubsetError(expr)
	if err == nil {
		t.Fatal("RowFilterSubsetError accepted an expression outside the subset")
	}
	if !strings.Contains(err.Error(), expr) {
		t.Errorf("publish-time validation dropped the offending expression; an operator cannot "+
			"tell which row_filter failed.\n  got: %s", err.Error())
	}
}

func TestRowFilterErrorDetailRequiresUnwrapping(t *testing.T) {
	_, err := CompileRowFilter("size(row['salary']) > 250000", Caller{})
	if err == nil {
		t.Fatal("CompileRowFilter accepted an expression outside the subset")
	}
	var rfe *RowFilterError
	if !errors.As(err, &rfe) {
		t.Fatalf("CompileRowFilter returned %T, want *RowFilterError so callers can reach Detail()", err)
	}
	if !strings.Contains(rfe.Detail(), "salary") {
		t.Errorf("Detail() omits the expression, leaving no operator-facing diagnostic: %s", rfe.Detail())
	}
	if strings.Contains(rfe.Error(), "salary") {
		t.Errorf("Error() carries the expression; it must stay safe for the agent-visible path: %s", rfe.Error())
	}
}
