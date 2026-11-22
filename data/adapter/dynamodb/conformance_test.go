package dynamodb_test

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestDynamoDB_Conformance(t *testing.T) {
	t.Parallel()

	drv := dyn.NewFakeDriver()
	drv.RegisterTable(dyn.TableDescription{
		TableName:   "users",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "id", AttributeType: "S"},
		},
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "id", KeyType: "HASH"},
		},
	})

	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			a, err := dyn.NewDynamoDBAdapter(drv, conformanceObserver{}, conformanceSandbox{})
			if err != nil {
				t.Fatalf("NewDynamoDBAdapter: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "dynamodb",
			Options: map[string]string{
				"region":            "us-east-1",
				"tables":            "users",
				"pk_users":          "id",
				"statement_timeout": "5s",
			},
		},

		ValidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "users",
			Filter: core.FilterDoc{Root: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "id",
				Values: []core.FilterValue{core.NewStringFilterValue("alice")},
			}},
		},

		ValidMutation: core.Mutation{
			Source:         "conf-source",
			Verb:           core.MutationVerbInsert,
			Target:         "users",
			IdempotencyKey: "conf-1",
			Record: map[string]core.FilterValue{
				"id":   core.NewStringFilterValue("alice"),
				"name": core.NewStringFilterValue("Alice"),
			},
		},

		InvalidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "users",
			Filter:    core.FilterDoc{Root: core.FilterNode{}},
		},

		RunAggregation:      false,
		RunSampleIntrospect: false,
		SkipSubscriptions:   true,
	})
}

type conformanceObserver struct{}

func (conformanceObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (conformanceObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (conformanceObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}

type conformanceSandbox struct{}

func (conformanceSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}
