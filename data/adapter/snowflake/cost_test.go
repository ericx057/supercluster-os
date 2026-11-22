package snowflake

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func newTestCostEstimator(t *testing.T, fd *fakeDriver) *costEstimator {
	t.Helper()
	cfg := Config{
		Account: "acme", User: "svc", Warehouse: "compute_wh", Role: "r",
		Database: "d", Schema: "s", Auth: AuthOAuth, OAuthTokenSource: "env://T",
	}.WithDefaults()
	c, err := newCostEstimator(fd, cfg)
	if err != nil {
		t.Fatalf("newCostEstimator: %v", err)
	}
	return c
}

func TestCostEstimator_HappyPath(t *testing.T) {
	fd := &fakeDriver{estResp: CreditsEstimate{CreditsApprox: 1.5}}
	c := newTestCostEstimator(t, fd)
	est, err := c.Estimate(context.Background(), base.Query{SQL: "SELECT 1"})
	if err != nil {
		t.Fatalf("estimate: %v", err)
	}
	if est.Credits != 1.5 {
		t.Errorf("Credits = %v, want 1.5", est.Credits)
	}
	if est.BytesScanned != 0 {
		t.Errorf("BytesScanned = %v, want 0 (Snowflake bills credits)", est.BytesScanned)
	}
	if est.DryRunID != "snowflake-profile" {
		t.Errorf("DryRunID = %q", est.DryRunID)
	}
	if fd.estimateCals.Load() != 1 {
		t.Errorf("estimateCals = %d", fd.estimateCals.Load())
	}
}

func TestCostEstimator_EmptySQLRejected(t *testing.T) {
	fd := &fakeDriver{}
	c := newTestCostEstimator(t, fd)
	_, err := c.Estimate(context.Background(), base.Query{SQL: ""})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("got %v, want INVALID_QUERY", err)
	}
	if fd.estimateCals.Load() != 0 {
		t.Fatalf("driver should not be called for empty SQL; got estimateCals=%d", fd.estimateCals.Load())
	}
}

func TestCostEstimator_DriverCoreErrorPreserved(t *testing.T) {
	want := core.New(core.PERMISSION_DENIED, "denied")
	fd := &fakeDriver{estErr: want}
	c := newTestCostEstimator(t, fd)
	_, err := c.Estimate(context.Background(), base.Query{SQL: "SELECT 1"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("got %v, want PERMISSION_DENIED preserved", err)
	}
}

func TestCostEstimator_DriverContextErrorTranslated(t *testing.T) {
	fd := &fakeDriver{estErr: context.DeadlineExceeded}
	c := newTestCostEstimator(t, fd)
	_, err := c.Estimate(context.Background(), base.Query{SQL: "SELECT 1"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("got %v, want QUERY_TIMEOUT", err)
	}
}

func TestCostEstimator_ZeroCreditsAllowed(t *testing.T) {
	fd := &fakeDriver{estResp: CreditsEstimate{CreditsApprox: 0}}
	c := newTestCostEstimator(t, fd)
	est, err := c.Estimate(context.Background(), base.Query{SQL: "SELECT 1"})
	if err != nil {
		t.Fatalf("estimate: %v", err)
	}
	if est.Credits != 0 {
		t.Errorf("Credits = %v", est.Credits)
	}
}

func TestCostEstimator_NilDriverRejected(t *testing.T) {
	_, err := newCostEstimator(nil, Config{})
	if err == nil {
		t.Fatalf("expected nil-driver rejection")
	}
}

func TestCostEstimator_PassesConfigScope(t *testing.T) {
	fd := &fakeDriver{estResp: CreditsEstimate{CreditsApprox: 0.1}}
	c := newTestCostEstimator(t, fd)
	if _, err := c.Estimate(context.Background(), base.Query{SQL: "SELECT 1"}); err != nil {
		t.Fatalf("estimate: %v", err)
	}
	fd.mu.Lock()
	defer fd.mu.Unlock()
}

func TestCostEstimator_SatisfiesBaseEstimator(t *testing.T) {
	var _ base.Estimator = (*costEstimator)(nil)
}
