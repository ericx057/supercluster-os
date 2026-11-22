package cleanse

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeSample struct {
	rows []Row
	err  error
}

func (f fakeSample) Sample(_ context.Context, _ string, _ []string, _ int) ([]Row, error) {
	return f.rows, f.err
}

func fixedClock() time.Time { return time.Unix(1700000000, 0).UTC() }

func TestPreviewChangeStats(t *testing.T) {
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{
			{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim", "lowercase"}},
			{ID: "2", Column: "email", Type: RuleTypeValidateQuarantine, Params: map[string]string{"matches": `^[^@]+@[^@]+\.[^@]+$`}},
		},
	}
	src := fakeSample{rows: []Row{
		{"email": " Alice@Corp.com "},
		{"email": "BADADDR"},
		{"email": "bob@corp.com"},
	}}
	redact := func(string) core.RedactionRule { return core.RedactionNone }
	res, err := preview(context.Background(), "t1", rs, src, NewReferenceRegistry(), redact, 10, fixedClock)
	if err != nil {
		t.Fatal(err)
	}
	if res.SampleSize != 3 {
		t.Errorf("sample size = %d, want 3", res.SampleSize)
	}
	if res.QuarantinedRows != 1 {
		t.Errorf("quarantined rows = %d, want 1", res.QuarantinedRows)
	}
	var email ColumnChange
	for _, c := range res.Columns {
		if c.Column == "email" {
			email = c
		}
	}
	if email.Changed != 2 {
		t.Errorf("email changed = %d, want 2", email.Changed)
	}
	if email.Quarantined != 1 {
		t.Errorf("email quarantined = %d, want 1", email.Quarantined)
	}
	if len(email.Examples) == 0 {
		t.Error("non-redacted column must carry before/after examples")
	}
}

func TestPreviewRedactedColumnHasNoExamples(t *testing.T) {
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{{ID: "1", Column: "ssn", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
	}
	src := fakeSample{rows: []Row{{"ssn": " 123-45-6789 "}}}
	redact := func(string) core.RedactionRule { return core.RedactionHash }
	res, err := preview(context.Background(), "t1", rs, src, NewReferenceRegistry(), redact, 10, fixedClock)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range res.Columns {
		if c.Column == "ssn" {
			if !c.Redacted {
				t.Error("ssn must be flagged redacted")
			}
			if len(c.Examples) != 0 {
				t.Errorf("redacted column leaked %d examples", len(c.Examples))
			}
			if c.Changed != 1 {
				t.Errorf("redacted column still counts changes: %d, want 1", c.Changed)
			}
		}
	}
}

type explodingSample struct{ t *testing.T }

func (e explodingSample) Sample(_ context.Context, _ string, _ []string, _ int) ([]Row, error) {
	e.t.Fatal("Sample must not be called when compile fails")
	return nil, nil
}

func TestPreviewCompileFailsBeforeRead(t *testing.T) {
	rs := Ruleset{
		Name: "r", Target: Target{Source: "s", Object: "o"},
		Rules: []Rule{{ID: "1", Column: "c", Type: RuleTypeValidateQuarantine, Params: map[string]string{"matches": "("}}},
	}
	src := explodingSample{t: t}
	if _, err := preview(context.Background(), "t1", rs, src, NewReferenceRegistry(), nil, 10, fixedClock); err == nil {
		t.Error("invalid rule must fail before sampling")
	}
}
