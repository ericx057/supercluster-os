package s3_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestS3_Conformance(t *testing.T) {
	t.Parallel()

	drv := NewFakeDriver()
	drv.RegisterBucket(s3pkg.BucketSpec{
		Name:         "conf-bucket",
		SSEAlgorithm: "AES256",
		Objects: map[string]any{
			"data/conf-key": FakeObject{Body: bytes.Repeat([]byte("c"), 16)},
		},
	})

	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			a, err := s3pkg.NewS3Adapter(drv, conformanceObserver{}, conformanceSandbox{})
			if err != nil {
				t.Fatalf("NewS3Adapter: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "s3",
			Options: map[string]string{
				"region":           "us-east-1",
				"buckets":          "conf-bucket",
				"allowed_prefixes": "data/",
			},
		},

		ValidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "conf-bucket/data/conf-key",
		},

		ValidMutation: core.Mutation{
			Source: "conf-source",
			Verb:   core.MutationVerbUpsert,
			Target: "conf-bucket/data/conf-mut",
			Record: map[string]core.FilterValue{
				"__body__": core.NewBytesFilterValue([]byte("conformance-payload")),
			},
		},

		InvalidQuery: core.Query{
			Source:    "conf-source",
			Operation: core.OperationSelect,
			Target:    "conf-bucket/secret/elsewhere",
		},

		RunAggregation:      false,
		RunSampleIntrospect: false,
		SkipSubscriptions:   true,
		SkipTransactions:    true,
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
