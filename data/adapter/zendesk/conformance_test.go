package zendesk

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestZendesk_Conformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			gate, svc, caller := testPolicyGate(t)
			a, err := New(
				WithPostgresDriver(fakePgDriver{}),
				WithObserver(&noopObserver{}),
				WithSandbox(&noopSandbox{}),
				WithAdapterVersion("conformance"),
				WithPolicyGate(gate),
				WithPolicyService(svc),
				WithPolicyCaller(caller),
				WithPolicySource("zendesk"),
			)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "zendesk",
			Options: map[string]string{
				"host": "db.internal", "database": "proj", "port": "5432", "sslmode": "require",
			},
		},
		ValidQuery:        core.Query{Source: "conf-source", Operation: core.OperationSelect, Target: "zendesk_tickets"},
		InvalidQuery:      core.Query{Source: "conf-source", Operation: core.OperationSelect, Target: ""},
		SkipTransactions:  true,
		SkipSubscriptions: true,
		SkipMutations:     true,
	})
}
