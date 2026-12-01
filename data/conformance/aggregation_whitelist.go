// Adapters advertising SupportsAggregation must implement core.Aggregator and
// reject InvalidAggregation with PERMISSION_DENIED; adapters that do not
// advertise it must not implement core.Aggregator.

package conformance

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func runAggregationWhitelist(t *testing.T, s Suite) {
	t.Helper()
	if !s.RunAggregation {
		t.Run("AggregationSkipped", func(t *testing.T) {
			t.Log("RunAggregation=false; family does not run aggregation conformance")
		})
		return
	}

	a := s.Factory(t)
	if a == nil {
		t.Fatal("conformance: Factory returned nil")
	}
	supports := a.Capabilities().SupportsAggregation
	_, isAggregator := a.(core.Aggregator)

	t.Run("Aggregator_InterfaceMatchesCapability", func(t *testing.T) {
		if supports && !isAggregator {
			t.Errorf("Capabilities.SupportsAggregation=true but adapter does NOT satisfy core.Aggregator")
		}
		if !supports && isAggregator {
			t.Errorf("Capabilities.SupportsAggregation=false but adapter DOES satisfy core.Aggregator — flags and interface must agree")
		}
	})

	if !supports {
		return
	}

	t.Run("Aggregator_RejectsInvalidPipelineWithPermissionDenied", func(t *testing.T) {
		freshA, conn := connectFresh(t, s)
		agg, _ := freshA.(core.Aggregator)
		_, err := agg.Aggregate(context.Background(), conn, s.InvalidAggregation)
		assertCoreError(t, err, core.PERMISSION_DENIED, core.INVALID_QUERY)
	})

	t.Run("Aggregator_AcceptsWhitelistedPipeline", func(t *testing.T) {
		freshA, conn := connectFresh(t, s)
		agg, _ := freshA.(core.Aggregator)
		if _, err := agg.Aggregate(context.Background(), conn, s.ValidAggregation); err != nil {
			t.Errorf("ValidAggregation rejected: %v", err)
		}
	})
}
