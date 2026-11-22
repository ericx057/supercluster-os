package conformance_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func validQuery() core.Query {
	return core.Query{
		Source:    "noop-source",
		Operation: core.OperationSelect,
		Target:    "users",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "email",
			// Leak canary for the redaction subtests.
			Values: []core.FilterValue{core.NewStringFilterValue("alice@example.com")},
		}},
	}
}

func invalidQuery() core.Query {
	return core.Query{
		Source:    "noop-source",
		Operation: core.OperationSelect,
		Target:    "",
	}
}

func validMutation() core.Mutation {
	return core.Mutation{
		Source:         "noop-source",
		Verb:           core.MutationVerbInsert,
		Target:         "users",
		IdempotencyKey: "test-key-1",
		Record: map[string]core.FilterValue{
			"email": core.NewStringFilterValue("alice@example.com"),
		},
	}
}

func TestConformance_NoopAdapter(t *testing.T) {
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			t.Helper()
			return conformance.NewNoopAdapter()
		},
		Config: core.ConnectionConfig{
			Tenant:    "tenant-A",
			SourceID:  "noop-source",
			Endpoint:  "memory://noop",
			AdapterID: core.AdapterID("noop"),
		},
		ValidQuery:    validQuery(),
		ValidMutation: validMutation(),
		InvalidQuery:  invalidQuery(),

		SkipSubscriptions: false,
		SkipTransactions:  false,
		SkipStreaming:     false,
	})
}
