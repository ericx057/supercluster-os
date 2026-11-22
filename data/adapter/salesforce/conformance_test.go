package salesforce

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestSalesforce_Conformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			a, err := New(
				WithDriver(conformanceSF{}),
				WithObserver(noopObserver{}),
				WithSandbox(noopSandbox{}),
				WithTokenSource(staticTS("conf")),
				WithAdapterVersion("conformance"),
			)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "salesforce",
			Options: map[string]string{
				"instance_url":  "https://acme.my.salesforce.com",
				"allowed_hosts": "acme.my.salesforce.com",
				"api_version":   "v59.0",
				"sobject":       "Account",
			},
		},
		ValidQuery: core.Query{Source: "conf-source", Operation: core.OperationSelect, Target: "Account"},
		ValidMutation: core.Mutation{
			Source: "conf-source",
			Verb:   core.MutationVerbUpsert,
			Target: "Account",
			Record: map[string]core.FilterValue{"Name": core.NewStringFilterValue("conf")},
		},
		InvalidQuery:      core.Query{Source: "conf-source", Operation: core.OperationSelect, Target: "://malformed"},
		SkipTransactions:  true,
		SkipSubscriptions: true,
		SkipMutations:     true,
	})
}
