package federation

import (
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestFederatedQuery_TypedNoStringLanguage(t *testing.T) {
	t.Run("targets and links are typed fields, not a query string", func(t *testing.T) {
		q := FederatedQuery{
			Targets: []Target{
				{Source: "zendesk", Object: "tickets", Predicates: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}}}},
				{Source: "gcalendar", Object: "events"},
			},
			Links: []LinkRef{{Name: "customer"}},
			Limit: 100,
		}
		if len(q.Targets) != 2 || q.Targets[0].Source != "zendesk" {
			t.Fatalf("intent did not round-trip: %+v", q)
		}
	})

	t.Run("record fields are string-encoded scalars", func(t *testing.T) {
		r := FederatedResult{Records: []FederatedRecord{{Fields: map[string]string{"id": "1"}}}, RowCount: 1}
		if r.Records[0].Fields["id"] != "1" {
			t.Fatal("record shape wrong")
		}
	})
}
