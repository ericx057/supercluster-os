package bigquery_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type costDriver struct {
	dryRunReq    bigquery.SubmitRequest
	dryRunResult bigquery.DryRunResult
	dryRunErr    error
	dryRunCalls  int
}

func (d *costDriver) SubmitJob(_ context.Context, _ bigquery.SubmitRequest) (bigquery.JobHandle, error) {
	return bigquery.JobHandle{}, nil
}

func (d *costDriver) PollJob(_ context.Context, _ bigquery.JobHandle) (base.JobState, error) {
	return base.JobPending, nil
}

func (d *costDriver) CancelJob(_ context.Context, _ bigquery.JobHandle) error {
	return nil
}

func (d *costDriver) DryRun(_ context.Context, req bigquery.SubmitRequest) (bigquery.DryRunResult, error) {
	d.dryRunReq = req
	d.dryRunCalls++
	return d.dryRunResult, d.dryRunErr
}

func (d *costDriver) StreamingInsert(_ context.Context, _ bigquery.TableRef, _ []bigquery.Row) error {
	return nil
}

func (d *costDriver) FetchChunk(_ context.Context, _ bigquery.JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{}, nil
}

func (d *costDriver) Close() error { return nil }

var _ bigquery.Driver = (*costDriver)(nil)

func newCostConfig() bigquery.Config {
	return bigquery.Config{
		Project:             "cfg-project",
		Dataset:             "cfg-dataset",
		Location:            "US",
		Auth:                bigquery.AuthWorkloadIdentity,
		DefaultQueryTimeout: 30 * time.Second,
	}
}

func TestCostEstimateHappyPath(t *testing.T) {
	t.Parallel()

	drv := &costDriver{
		dryRunResult: bigquery.DryRunResult{BytesProcessed: 5000, CacheHit: false},
	}
	est, err := bigquery.NewCostEstimatorForTest(drv, newCostConfig())
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	got, err := est.Estimate(context.Background(), base.Query{SQL: "select 1"})
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	want := base.Estimate{
		BytesScanned: 5000,
		Credits:      0,
		DryRunID:     "dry-run",
	}
	if got != want {
		t.Fatalf("Estimate = %+v, want %+v", got, want)
	}
	if drv.dryRunCalls != 1 {
		t.Fatalf("DryRun calls = %d, want 1", drv.dryRunCalls)
	}
}

func TestCostEstimateCacheHitYieldsZeroBytes(t *testing.T) {
	t.Parallel()

	drv := &costDriver{
		dryRunResult: bigquery.DryRunResult{BytesProcessed: 9999, CacheHit: true},
	}
	est, err := bigquery.NewCostEstimatorForTest(drv, newCostConfig())
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	got, err := est.Estimate(context.Background(), base.Query{SQL: "select 1"})
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	if got.BytesScanned != 0 {
		t.Fatalf("BytesScanned = %d, want 0 (cache hit)", got.BytesScanned)
	}
	if got.DryRunID != "dry-run" {
		t.Fatalf("DryRunID = %q, want %q", got.DryRunID, "dry-run")
	}
}

func TestCostEstimateEmptySQLShortCircuits(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	est, err := bigquery.NewCostEstimatorForTest(drv, newCostConfig())
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	got, gotErr := est.Estimate(context.Background(), base.Query{SQL: ""})
	if gotErr == nil {
		t.Fatal("Estimate(empty SQL): want error, got nil")
	}
	if got != (base.Estimate{}) {
		t.Fatalf("Estimate = %+v, want zero value", got)
	}
	if drv.dryRunCalls != 0 {
		t.Fatalf("DryRun calls = %d, want 0 (driver must NOT be called)", drv.dryRunCalls)
	}

	var cerr *core.Error
	if !errors.As(gotErr, &cerr) {
		t.Fatalf("err is not *core.Error: %v", gotErr)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("Code = %v, want INVALID_QUERY", cerr.Code)
	}
}

func TestCostEstimateWrapsDriverError(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	drv := &costDriver{dryRunErr: boom}
	est, err := bigquery.NewCostEstimatorForTest(drv, newCostConfig())
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	got, gotErr := est.Estimate(context.Background(), base.Query{SQL: "select 1"})
	if gotErr == nil {
		t.Fatal("Estimate: want error, got nil")
	}
	if got != (base.Estimate{}) {
		t.Fatalf("Estimate = %+v, want zero value on error", got)
	}
	if !strings.Contains(gotErr.Error(), "dry-run") {
		t.Errorf("error %q missing 'dry-run' marker", gotErr.Error())
	}
	if !errors.Is(gotErr, boom) {
		t.Errorf("errors.Is(err, boom) = false; err = %v", gotErr)
	}
}

func TestCostEstimateProjectFallsBackToConfig(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	cfg := newCostConfig()
	cfg.Project = "p1"
	est, err := bigquery.NewCostEstimatorForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	q := base.Query{SQL: "select 1"}
	if _, err := est.Estimate(context.Background(), q); err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	if drv.dryRunReq.Project != "p1" {
		t.Fatalf("DryRun Project = %q, want %q (from Config.Project)",
			drv.dryRunReq.Project, "p1")
	}
}

func TestCostEstimateExplicitQueryProjectWins(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	cfg := newCostConfig()
	cfg.Project = "p1"
	est, err := bigquery.NewCostEstimatorForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	q := base.Query{SQL: "select 1", Project: "p2"}
	if _, err := est.Estimate(context.Background(), q); err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	if drv.dryRunReq.Project != "p2" {
		t.Fatalf("DryRun Project = %q, want %q (from Query.Project)",
			drv.dryRunReq.Project, "p2")
	}
}

func TestCostEstimateDatasetFromConfig(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	cfg := newCostConfig()
	cfg.Dataset = "ds-x"
	est, err := bigquery.NewCostEstimatorForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	if _, err := est.Estimate(context.Background(), base.Query{SQL: "select 1"}); err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	if drv.dryRunReq.Dataset != "ds-x" {
		t.Fatalf("DryRun Dataset = %q, want %q (from Config.Dataset)",
			drv.dryRunReq.Dataset, "ds-x")
	}
}

func TestCostEstimateForwardsLabelsAndParameters(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	est, err := bigquery.NewCostEstimatorForTest(drv, newCostConfig())
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	q := base.Query{
		SQL:    "select * from t",
		Labels: map[string]string{"team": "data"},
		Parameters: []core.Parameter{
			{Name: "p1", Value: 42},
		},
	}
	if _, err := est.Estimate(context.Background(), q); err != nil {
		t.Fatalf("Estimate: %v", err)
	}

	if drv.dryRunReq.SQL != q.SQL {
		t.Errorf("DryRun SQL = %q, want %q", drv.dryRunReq.SQL, q.SQL)
	}
	if v, ok := drv.dryRunReq.Labels["team"]; !ok || v != "data" {
		t.Errorf("DryRun Labels = %v, want {team:data}", drv.dryRunReq.Labels)
	}
	if len(drv.dryRunReq.Parameters) != 1 || drv.dryRunReq.Parameters[0].Name != "p1" {
		t.Errorf("DryRun Parameters = %+v, want [{Name:p1 ...}]", drv.dryRunReq.Parameters)
	}
}

func TestCostEstimateDeadlineFromContext(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	cfg := newCostConfig()
	cfg.DefaultQueryTimeout = 30 * time.Second
	est, err := bigquery.NewCostEstimatorForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	expected := time.Now().Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), expected)
	defer cancel()

	if _, err := est.Estimate(ctx, base.Query{SQL: "select 1"}); err != nil {
		t.Fatalf("Estimate: %v", err)
	}

	delta := drv.dryRunReq.Deadline.Sub(expected)
	if delta < 0 {
		delta = -delta
	}
	if delta > 100*time.Millisecond {
		t.Fatalf("Deadline = %v, want within 100ms of %v (delta %v)",
			drv.dryRunReq.Deadline, expected, delta)
	}
}

func TestCostEstimateDeadlineFallsBackToConfigTimeout(t *testing.T) {
	t.Parallel()

	drv := &costDriver{}
	cfg := newCostConfig()
	cfg.DefaultQueryTimeout = 42 * time.Second
	est, err := bigquery.NewCostEstimatorForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}

	before := time.Now()
	if _, err := est.Estimate(context.Background(), base.Query{SQL: "select 1"}); err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	after := time.Now()

	wantLow := before.Add(42 * time.Second).Add(-1 * time.Second)
	wantHigh := after.Add(42 * time.Second).Add(1 * time.Second)
	got := drv.dryRunReq.Deadline
	if got.Before(wantLow) || got.After(wantHigh) {
		t.Fatalf("Deadline = %v, want in [%v, %v]", got, wantLow, wantHigh)
	}
}

func TestCostEstimatorImplementsBaseEstimator(t *testing.T) {
	t.Parallel()
	drv := &costDriver{}
	est, err := bigquery.NewCostEstimatorForTest(drv, newCostConfig())
	if err != nil {
		t.Fatalf("NewCostEstimatorForTest: %v", err)
	}
	var _ base.Estimator = est
}

func TestCostEstimatorNilDriverRejected(t *testing.T) {
	t.Parallel()
	est, err := bigquery.NewCostEstimatorForTest(nil, newCostConfig())
	if err == nil {
		t.Fatalf("NewCostEstimatorForTest(nil): want error, got estimator %+v", est)
	}
	if est != nil {
		t.Fatalf("estimator = %+v, want nil on error", est)
	}
}
