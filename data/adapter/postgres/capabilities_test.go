package postgres

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestCapabilities_ReturnsExpectedValues(t *testing.T) {
	t.Parallel()

	caps := Capabilities()

	if !caps.SupportsStreaming {
		t.Error("SupportsStreaming should be true")
	}
	if !caps.SupportsTransactions {
		t.Error("SupportsTransactions should be true")
	}
	if caps.SupportsSubscriptions {
		t.Error("SupportsSubscriptions should be false")
	}
	if caps.SupportsSchemaWrite {
		t.Error("SupportsSchemaWrite should be false")
	}

	if caps.ConsistencyModel != core.ConsistencyStrong {
		t.Errorf("ConsistencyModel: got %v, want ConsistencyStrong", caps.ConsistencyModel)
	}
}
