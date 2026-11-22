package mongodb

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestMongoDB_Conformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			drv := &fakeDriver{}
			a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{})
			if err != nil {
				t.Fatalf("NewMongoDBAdapter: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "test-tenant",
			SourceID:  "test-source",
			AdapterID: "mongodb",
			Options: map[string]string{
				"host":              "127.0.0.1",
				"database":          "confdb",
				"statement_timeout": "5s",
			},
		},
		ValidQuery: core.Query{
			Source:    "test-source",
			Operation: core.OperationSelect,
			Target:    "users",
			Filter: core.FilterDoc{Root: core.FilterNode{
				Op: core.FilterOpEq, Field: "tenant",
				Values: []core.FilterValue{core.NewStringFilterValue("acme")},
			}},
		},
		InvalidQuery: core.Query{
			Source:    "test-source",
			Operation: core.OperationScan,
			Target:    "users",
			Filter: core.FilterDoc{Root: core.FilterNode{
				Op: core.FilterOpEq, Field: "tenant",
				Values: []core.FilterValue{core.NewStringFilterValue("acme")},
			}},
		},
		ValidMutation: core.Mutation{
			Source:         "test-source",
			Verb:           core.MutationVerbInsert,
			Target:         "users",
			IdempotencyKey: "conf-1",
			Record:         map[string]core.FilterValue{"name": core.NewStringFilterValue("alice")},
		},
		RunAggregation:      true,
		RunSampleIntrospect: true,
		ValidAggregation: core.Aggregation{
			Source: "test-source", Target: "users",
			Stages: []core.AggregationStage{
				{Op: core.AggregationOpMatch, Values: map[string]core.FilterValue{
					"tenant": core.NewStringFilterValue("acme"),
				}},
				{Op: core.AggregationOpLimit, N: 5},
			},
		},
		InvalidAggregation: core.Aggregation{
			Source: "test-source", Target: "users",
			Stages: []core.AggregationStage{
				{Op: core.AggregationOpUnspecified},
			},
		},
	})
}
