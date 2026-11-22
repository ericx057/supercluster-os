package graphql_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/graphql"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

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

type conformanceFakeDriver struct{}

func (conformanceFakeDriver) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	if req.URL.Path == "/slow" {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	body := []byte(`{"data":{"item":{"id":"conf","name":"item"}}}`)
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{},
		Body:          http.NoBody,
		ContentLength: int64(len(body)),
		Request:       req,
	}, nil
}

const conformanceOps = `[
  {
    "name": "GetItem",
    "kind": "query",
    "document": "query GetItem($id: ID!) { item(id: $id) { id name } }",
    "variables": {"id": {"type": "ID!", "required": true}}
  },
  {
    "name": "AddItem",
    "kind": "mutation",
    "document": "mutation AddItem($name: String!) { addItem(name: $name) { id } }",
    "variables": {"name": {"type": "String!", "required": true}}
  }
]`

func TestGraphQL_Conformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			a, err := graphql.New(
				graphql.WithDriver(conformanceFakeDriver{}),
				graphql.WithObserver(conformanceObserver{}),
				graphql.WithSandbox(conformanceSandbox{}),
				graphql.WithAdapterVersion("conformance"),
			)
			if err != nil {
				t.Fatalf("graphql.New: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "graphql",
			Options: map[string]string{
				"endpoint":      "https://gql.example.test/graphql",
				"allowed_hosts": "gql.example.test",
				"auth":          "bearer",
				"auth_token":    "conf",
				"operations":    conformanceOps,
			},
		},
		ValidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "GetItem",
			Filter: core.FilterDoc{
				Root: core.FilterNode{
					Op:     core.FilterOpEq,
					Field:  "id",
					Values: []core.FilterValue{core.NewStringFilterValue("42")},
				},
			},
		},
		ValidMutation: core.Mutation{
			Source: "conf-source",
			Verb:   core.MutationVerbInsert,
			Target: "AddItem",
			Record: map[string]core.FilterValue{
				"name": core.NewStringFilterValue("conformance"),
			},
		},
		InvalidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "NotAnOperation",
		},
		RunAggregation:      false,
		RunSampleIntrospect: false,
		SkipSubscriptions:   true,
		SkipTransactions:    true,
	})
}
