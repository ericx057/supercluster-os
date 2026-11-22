package mongodb

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func makeMongoAdapter(t *testing.T) (*MongoDBAdapter, *fakeDriver) {
	t.Helper()
	drv := &fakeDriver{}
	a, err := NewMongoDBAdapter(drv, &mongoTestObserver{}, &mongoTestSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	if a == nil {
		t.Fatal("NewMongoDBAdapter: returned nil adapter")
	}
	return a, drv
}

func TestMongoDBAdapter_Capabilities_AdvertisesSpec(t *testing.T) {
	t.Parallel()
	a, _ := makeMongoAdapter(t)
	caps := a.Capabilities()
	if !caps.SupportsStreaming {
		t.Error("Capabilities.SupportsStreaming: got false, want true")
	}
	if !caps.SupportsTransactions {
		t.Error("Capabilities.SupportsTransactions: got false, want true")
	}
	if caps.SupportsSubscriptions {
		t.Error("Capabilities.SupportsSubscriptions: got true, want false (deferred)")
	}
	if !caps.SupportsAggregation {
		t.Error("Capabilities.SupportsAggregation: got false, want true")
	}
	if caps.MaxRowsPerQuery <= 0 {
		t.Errorf("Capabilities.MaxRowsPerQuery = %d, want > 0", caps.MaxRowsPerQuery)
	}
	if caps.ConsistencyModel != core.ConsistencyStrong {
		t.Errorf("Capabilities.ConsistencyModel = %v, want ConsistencyStrong", caps.ConsistencyModel)
	}
}

func TestMongoDBAdapter_Capabilities_StableAcrossCalls(t *testing.T) {
	t.Parallel()
	a, _ := makeMongoAdapter(t)
	a1 := a.Capabilities()
	a2 := a.Capabilities()
	if a1 != a2 {
		t.Errorf("Capabilities not stable: a1=%+v a2=%+v", a1, a2)
	}
}

type mongoTestObserver struct{}

func (o *mongoTestObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (o *mongoTestObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}
func (o *mongoTestObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type mongoTestSandbox struct{}

func (s *mongoTestSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}
