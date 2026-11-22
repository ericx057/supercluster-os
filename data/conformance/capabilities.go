package conformance

import (
	"context"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func runCapabilities(t *testing.T, s Suite) {
	t.Helper()

	t.Run("Capabilities_ReturnsConsistentStructAcrossCalls", func(t *testing.T) {
		a := s.Factory(t)
		c1 := a.Capabilities()
		c2 := a.Capabilities()
		if !reflect.DeepEqual(c1, c2) {
			t.Fatalf("Capabilities not deterministic across calls: %+v vs %+v", c1, c2)
		}
	})

	t.Run("Subscribe_OnNonSupportingAdapter_ReturnsFeatureDisabled", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		caps := a.Capabilities()
		if caps.SupportsSubscriptions {
			if s.SkipSubscriptions {
				t.Skip("adapter supports subscriptions; suite skipped")
			}
			t.Skip("adapter advertises SupportsSubscriptions=true; this gate tests the negative path")
		}
		_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: s.ValidQuery.Target})
		if err == nil {
			t.Fatal("Subscribe returned nil on a non-supporting adapter")
		}
		assertCoreError(t, err, core.FEATURE_DISABLED)
	})

	t.Run("Transaction_OnNonSupportingAdapter_ReturnsFeatureDisabled", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		caps := a.Capabilities()
		if caps.SupportsTransactions {
			if s.SkipTransactions {
				t.Skip("adapter supports transactions; suite skipped")
			}
			t.Skip("adapter advertises SupportsTransactions=true; this gate tests the negative path")
		}
		err := a.Transaction(context.Background(), conn, func(ctx context.Context, txn core.Connection) error {
			return nil
		})
		if err == nil {
			t.Fatal("Transaction returned nil on a non-supporting adapter")
		}
		assertCoreError(t, err, core.FEATURE_DISABLED)
	})

	t.Run("Stream_OnNonSupportingAdapter_ReturnsFeatureDisabled", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		caps := a.Capabilities()
		if caps.SupportsStreaming {
			if s.SkipStreaming {
				t.Skip("adapter supports streaming; suite skipped")
			}
			t.Skip("adapter advertises SupportsStreaming=true; this gate tests the negative path")
		}
		_, err := a.Stream(context.Background(), conn, s.ValidQuery)
		if err == nil {
			t.Fatal("Stream returned nil on a non-supporting adapter")
		}
		assertCoreError(t, err, core.FEATURE_DISABLED)
	})

	t.Run("Capabilities_MaxResultBytes_IsRespected", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		caps := a.Capabilities()
		if caps.MaxResultBytes <= 0 {
			t.Skip("adapter does not advertise a MaxResultBytes cap")
		}
		r, err := a.Query(context.Background(), conn, s.ValidQuery)
		if err != nil {
			t.Skipf("Query failed; cannot assert byte cap (not a capabilities bug): %v", err)
		}
		if r.BytesRead > caps.MaxResultBytes {
			t.Errorf("Result.BytesRead=%d exceeds Capabilities.MaxResultBytes=%d",
				r.BytesRead, caps.MaxResultBytes)
		}
	})
}
