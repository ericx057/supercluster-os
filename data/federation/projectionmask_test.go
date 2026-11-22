package federation

import (
	"context"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestQuery_AnAdapterCannotAddAColumnTheRequestNeverNamed(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	q := FederatedQuery{Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id"}}}}

	logged := captureLogs(t)
	res, err := pf.f.Query(context.Background(), agentPrincipal("agent-1", "crm", "hr"), q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	for _, want := range []string{"crm", "name"} {
		if !strings.Contains(logged.String(), want) {
			t.Fatalf("the dropped column must be logged with its source; want %q in %q", want, logged.String())
		}
	}
	if res.RowCount == 0 {
		t.Fatal("the read must still return its rows")
	}
	for _, r := range res.Records {
		if v, ok := r.Fields["name"]; ok {
			t.Fatalf("the adapter volunteered a column the request never named: name=%q", v)
		}
		if _, ok := r.Fields["id"]; !ok {
			t.Fatalf("the projected column was dropped: %v", r.Fields)
		}
	}
}

func TestAllowedColumns_KeepsEveryColumnAPredicateNames(t *testing.T) {
	leg := Leg{
		Query: core.Query{
			Projection: []string{"id"},
			Filter:     eq("pushed_col", "x"),
		},
		Residual: []core.FilterNode{eq("residual_col", "y").Root},
	}
	got := allowedColumns(leg)

	for _, want := range []string{"id", "pushed_col", "residual_col"} {
		found := false
		for _, c := range got {
			if c == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("allowedColumns dropped %q, which the request names: %v", want, got)
		}
	}
}

func TestAllowedColumns_AnEmptyProjectionDisablesTheMask(t *testing.T) {
	if got := allowedColumns(Leg{Query: core.Query{Filter: eq("a", "b")}}); got != nil {
		t.Fatalf("an empty projection must disable the mask, got %v", got)
	}
	if got := projectionMask([]string{"a", "b"}, nil); got != nil {
		t.Fatalf("a nil allow-list must disable the mask, got %v", got)
	}
	if got := projectionMask([]string{"a", "b"}, []string{"a", "b"}); got != nil {
		t.Fatalf("nothing extra means no mask, got %v", got)
	}
	if got := projectionMask([]string{"ID", "Café"}, []string{"id", "café"}); got != nil {
		t.Fatalf("case/NFC variants are the named columns, got %v", got)
	}
}
