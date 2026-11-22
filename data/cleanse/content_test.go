package cleanse

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestPreviewNeverLeaksRedactedValues(t *testing.T) {
	const secret = "123-45-6789"
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "people"},
		Rules: []Rule{
			{ID: "1", Column: "ssn", Type: RuleTypeNormalize, Ops: []string{"trim"}},
			{ID: "2", Column: "email", Type: RuleTypeNormalize, Ops: []string{"lowercase"}},
		},
	}
	src := fakeSample{rows: []Row{{"ssn": " " + secret + " ", "email": "X@Y.com"}}}
	redact := func(col string) core.RedactionRule {
		if col == "ssn" {
			return core.RedactionHash
		}
		return core.RedactionNone
	}
	res, err := preview(context.Background(), "t1", rs, src, NewReferenceRegistry(), redact, 10, fixedClock)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(res)
	if strings.Contains(string(b), secret) {
		t.Fatalf("redacted value leaked into preview output: %s", b)
	}
	if !strings.Contains(string(b), "x@y.com") {
		t.Error("non-redacted example should be present")
	}
}
