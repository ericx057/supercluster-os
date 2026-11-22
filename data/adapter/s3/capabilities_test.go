package s3_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

func newCapabilitiesAdapter(t *testing.T) *s3pkg.S3Adapter {
	t.Helper()
	d := NewFakeDriver()
	a, err := s3pkg.NewS3Adapter(d, nil, nil)
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	return a
}

func TestS3Capabilities_SupportsStreamingTrue(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	if got := a.Capabilities().SupportsStreaming; !got {
		t.Errorf("SupportsStreaming = %v, want true", got)
	}
}

func TestS3Capabilities_SupportsTransactionsFalse(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	if got := a.Capabilities().SupportsTransactions; got {
		t.Errorf("SupportsTransactions = %v, want false", got)
	}
}

func TestS3Capabilities_SupportsSubscriptionsFalse(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	if got := a.Capabilities().SupportsSubscriptions; got {
		t.Errorf("SupportsSubscriptions = %v, want false", got)
	}
}

func TestS3Capabilities_SupportsSchemaWriteFalse(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	if got := a.Capabilities().SupportsSchemaWrite; got {
		t.Errorf("SupportsSchemaWrite = %v, want false", got)
	}
}

func TestS3Capabilities_SupportsAggregationFalse(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	if got := a.Capabilities().SupportsAggregation; got {
		t.Errorf("SupportsAggregation = %v, want false", got)
	}
}

func TestS3Capabilities_SupportsAsyncQueryFalse(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	if got := a.Capabilities().SupportsAsyncQuery; got {
		t.Errorf("SupportsAsyncQuery = %v, want false", got)
	}
}

func TestS3Capabilities_ConsistencyModel_StrongAfterWrite(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	got := a.Capabilities().ConsistencyModel
	if got != core.ConsistencyStrong {
		t.Errorf("ConsistencyModel = %v (%d), want ConsistencyStrong (%d)",
			got, int(got), int(core.ConsistencyStrong))
	}
}

func TestS3Capabilities_StableAcrossCalls(t *testing.T) {
	a := newCapabilitiesAdapter(t)
	first := a.Capabilities()
	for i := 1; i < 100; i++ {
		got := a.Capabilities()
		if got != first {
			t.Fatalf("call %d: Capabilities() returned %+v, want %+v", i+1, got, first)
		}
	}
}
