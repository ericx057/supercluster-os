package conformance

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Factory is called once per top-level subtest and must return a clean adapter.
type Factory func(t *testing.T) core.Adapter

type Suite struct {
	Factory Factory

	// Tenant and SourceID must be non-empty.
	Config core.ConnectionConfig

	SkipSubscriptions bool

	SkipTransactions bool

	SkipStreaming bool

	// SkipMutations skips the Mutate cancellation subtests for read-only adapters.
	SkipMutations bool

	// An empty Result is acceptable.
	ValidQuery core.Query

	ValidMutation core.Mutation

	InvalidQuery core.Query

	// RunAggregation enables the Aggregator dimension; ValidAggregation and
	// InvalidAggregation are then required.
	RunAggregation bool

	ValidAggregation core.Aggregation

	InvalidAggregation core.Aggregation

	RunSampleIntrospect bool
}

// Validate reports the first missing required field.
func (s Suite) Validate() error {
	if s.Factory == nil {
		return errMissingFactory
	}
	if s.Config.Tenant == "" {
		return errMissingTenant
	}
	if s.Config.SourceID == "" {
		return errMissingSourceID
	}
	return nil
}

type suiteErr struct{ msg string }

func (e *suiteErr) Error() string { return e.msg }

var (
	errMissingFactory  = &suiteErr{msg: "conformance: Suite.Factory is required"}
	errMissingTenant   = &suiteErr{msg: "conformance: Suite.Config.Tenant is required"}
	errMissingSourceID = &suiteErr{msg: "conformance: Suite.Config.SourceID is required"}
)

func Run(t *testing.T, s Suite) {
	t.Helper()
	if err := s.Validate(); err != nil {
		t.Fatal(err.Error())
	}
	t.Run("Lifecycle", func(t *testing.T) { runLifecycle(t, s) })
	t.Run("Cancellation", func(t *testing.T) { runCancellation(t, s) })
	t.Run("Errors", func(t *testing.T) { runErrors(t, s) })
	t.Run("Capabilities", func(t *testing.T) { runCapabilities(t, s) })
	t.Run("Redaction", func(t *testing.T) { runRedaction(t, s) })
	t.Run("SandboxCompliance", func(t *testing.T) { runSandboxCompliance(t, s) })
	t.Run("AggregationWhitelist", func(t *testing.T) { runAggregationWhitelist(t, s) })
	t.Run("SampleIntrospect", func(t *testing.T) { runSampleIntrospect(t, s) })
	t.Run("ResultPipeline", func(t *testing.T) { runResultPipeline(t, s) })
}

func connectFresh(t *testing.T, s Suite) (core.Adapter, core.Connection) {
	t.Helper()
	a := s.Factory(t)
	if a == nil {
		t.Fatal("conformance: Factory returned nil")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	conn, err := a.Connect(ctx, s.Config)
	if err != nil {
		t.Fatalf("conformance: Connect with valid config failed: %v", err)
	}
	t.Cleanup(func() {
		_ = a.Close(conn)
	})
	return a, conn
}

func assertCoreError(t *testing.T, err error, want ...core.ErrorCode) *core.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("conformance: expected error %v, got nil", codeNames(want))
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("conformance: expected *core.Error, got %T: %v", err, err)
	}
	for _, w := range want {
		if ce.Code == w {
			return ce
		}
	}
	t.Fatalf("conformance: expected one of %v, got %v", codeNames(want), ce.Code)
	return ce
}

func codeNames(codes []core.ErrorCode) []string {
	out := make([]string, 0, len(codes))
	for _, c := range codes {
		out = append(out, c.String())
	}
	return out
}
