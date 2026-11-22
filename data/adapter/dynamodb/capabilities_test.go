package dynamodb_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const max5MiB int64 = 5 * 1024 * 1024

func TestCapabilities_SupportsTransactions(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.Capabilities().SupportsTransactions; !got {
		t.Errorf("Capabilities.SupportsTransactions = %v, want true", got)
	}
}

func TestCapabilities_SupportsStreaming(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.Capabilities().SupportsStreaming; !got {
		t.Errorf("Capabilities.SupportsStreaming = %v, want true", got)
	}
}

func TestCapabilities_DoesNotSupportSubscriptions(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.Capabilities().SupportsSubscriptions; got {
		t.Errorf("Capabilities.SupportsSubscriptions = %v, want false", got)
	}
}

func TestCapabilities_DoesNotSupportAggregation(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.Capabilities().SupportsAggregation; got {
		t.Errorf("Capabilities.SupportsAggregation = %v, want false", got)
	}
}

func TestCapabilities_StrongConsistency(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.Capabilities().ConsistencyModel; got != core.ConsistencyStrong {
		t.Errorf("Capabilities.ConsistencyModel = %v, want ConsistencyStrong", got)
	}
}

func TestCapabilities_MaxResultBytesIs5MiB(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.Capabilities().MaxResultBytes; got != max5MiB {
		t.Errorf("Capabilities.MaxResultBytes = %d, want %d", got, max5MiB)
	}
}

func TestCapabilities_IsPure(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	c1 := a.Capabilities()
	c2 := a.Capabilities()
	if c1 != c2 {
		t.Errorf("Capabilities not stable across calls:\n  c1=%+v\n  c2=%+v", c1, c2)
	}
}
