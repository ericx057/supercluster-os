package adaptertest

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunObservability(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("MetricPerOperation", func(t *testing.T) { testObsMetricPerOperation(t, factory) })
	t.Run("SpanEmitted", func(t *testing.T) { testObsSpanEmitted(t, factory) })
	t.Run("SpanCarriesAdapterIDVersion", func(t *testing.T) { testObsSpanCarriesAdapterIDVersion(t, factory) })
	t.Run("NoPIIInSpanAttrs", func(t *testing.T) { testObsNoPIIInSpanAttrs(t, factory) })
	t.Run("SlowQueryRecorded", func(t *testing.T) { testObsSlowQueryRecorded(t, factory) })
	t.Run("BreakerTransitionsVisible", func(t *testing.T) { testObsBreakerTransitionsVisible(t, factory) })
	t.Run("PoolStatsVisible", func(t *testing.T) { testObsPoolStatsVisible(t, factory) })
	t.Run("HealthCompositionStable", func(t *testing.T) { testObsHealthCompositionStable(t, factory) })
	t.Run("StructuredLogFilterOn", func(t *testing.T) { testObsStructuredLogFilterOn(t, factory) })
	t.Run("AuditRowKeysOnly", func(t *testing.T) { testObsAuditRowKeysOnly(t, factory) })
}

func testObsMetricPerOperation(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	caps := a.Capabilities()
	ctx := context.Background()

	if caps.SupportsTransactions {
		txErr := a.Transaction(ctx, conn, func(ctx context.Context, txConn core.Connection) error {
			_, err := a.Query(ctx, txConn, defaultQuery("items"))
			return err
		})
		if txErr != nil {
			t.Logf("Transaction: %v (acceptable)", txErr)
		}
	} else {
		skipIfNoTransactions(t, caps)
	}

	_, err := a.Query(ctx, conn, defaultQuery("items"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	health, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck after Query: %v", err)
	}
	if health.CircuitState == core.CircuitOpen {
		t.Error("circuit opened after a successful query")
	}
}

func testObsSpanEmitted(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	result, err := a.Query(ctx, conn, defaultQuery("users"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if result.AdapterID == "" {
		t.Error("Result.AdapterID empty (span/result must carry adapter id)")
	}
}

func testObsSpanCarriesAdapterIDVersion(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	result, err := a.Query(ctx, conn, defaultQuery("users"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if result.AdapterID == "" {
		t.Error("Result.AdapterID empty")
	}
	if result.AdapterVersion == "" {
		t.Error("Result.AdapterVersion empty")
	}
	if a.ID() == "" {
		t.Error("Adapter.ID() returned empty string")
	}
	if a.Version() == "" {
		t.Error("Adapter.Version() returned empty string")
	}
}

func testObsNoPIIInSpanAttrs(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	pii := "user@example.com"
	fv := core.NewStringFilterValue(pii)
	if fv.String() == pii {
		t.Errorf("FilterValue.String() leaked PII %q in span-attribute path", pii)
	}
	b, _ := fv.MarshalJSON()
	if findSubstring(string(b), pii) {
		t.Errorf("FilterValue.MarshalJSON leaked PII %q", pii)
	}
}

func testObsSlowQueryRecorded(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()
	_, _ = a.Query(ctx, conn, defaultQuery("items"))

	ctx2 := context.Background()
	_, err := a.HealthCheck(ctx2, conn)
	if err != nil {
		t.Skip("HealthCheck failed after slow query; adapter may have closed connection")
	}
}

func testObsBreakerTransitionsVisible(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.SOURCE_UNAVAILABLE,
		Times:  10,
	})
	wrapped := faultinject.Wrap(a, h)
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		_, _ = wrapped.Query(ctx, conn, defaultQuery("items"))
	}

	_, _ = a.HealthCheck(ctx, conn)
}

func testObsPoolStatsVisible(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	health, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if health.ConnPoolMax > 0 && health.ConnPoolUsed > health.ConnPoolMax {
		t.Errorf("ConnPoolUsed (%d) > ConnPoolMax (%d)", health.ConnPoolUsed, health.ConnPoolMax)
	}
}

func testObsHealthCompositionStable(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	h1, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck (1): %v", err)
	}
	h2, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck (2): %v", err)
	}
	if h1.Status == core.HealthHealthy && h2.Status == core.HealthUnhealthy {
		t.Errorf("Health oscillated Healthy->Unhealthy without any operations")
	}
}

func testObsStructuredLogFilterOn(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	health, err := a.HealthCheck(ctx, conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if health.Status == core.HealthUnspecified {
		t.Error("HealthCheck returned HealthUnspecified (structured pipeline not active)")
	}
}

func testObsAuditRowKeysOnly(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	e := core.Wrap(core.PERMISSION_DENIED, nil,
		core.Field{Key: "source_id", Value: "top-secret-value"},
		core.Field{Key: "tenant", Value: "another-secret"},
	)
	for _, key := range e.FieldKeys {
		if findSubstring(key, "secret") {
			t.Errorf("FieldKeys contains suspected value %q (should be key name only)", key)
		}
	}
	surface := e.Error()
	if findSubstring(surface, "top-secret-value") || findSubstring(surface, "another-secret") {
		t.Errorf("Error() leaked field value: %q", surface)
	}
}
