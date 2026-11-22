package rest_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/rest"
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
	status := http.StatusOK
	switch req.URL.Path {
	case "/v1/items":
		status = http.StatusOK
	default:
		status = http.StatusNotFound
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{},
		Body:       http.NoBody,
	}, nil
}

func TestREST_Conformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			a, err := rest.New(
				rest.WithDriver(conformanceFakeDriver{}),
				rest.WithObserver(conformanceObserver{}),
				rest.WithSandbox(conformanceSandbox{}),
				rest.WithAdapterVersion("conformance"),
			)
			if err != nil {
				t.Fatalf("rest.New: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "rest",
			Options: map[string]string{
				"base_url":      "https://api.example.test/v1",
				"allowed_hosts": "api.example.test",
				"auth":          "bearer",
				"auth_token":    "conf",
			},
		},
		ValidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "/items",
		},
		ValidMutation: core.Mutation{
			Source: "conf-source",
			Verb:   core.MutationVerbUpsert,
			Target: "/items",
			Record: map[string]core.FilterValue{
				"name": core.NewStringFilterValue("conformance"),
			},
		},
		InvalidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "://malformed",
		},
		RunAggregation:      false,
		RunSampleIntrospect: false,
		SkipSubscriptions:   true,
		SkipTransactions:    true,
	})
}
