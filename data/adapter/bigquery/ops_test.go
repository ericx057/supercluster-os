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

type recordingDriver struct {
	submitReq    bigquery.SubmitRequest
	submitHandle bigquery.JobHandle
	submitErr    error

	pollHandle bigquery.JobHandle
	pollState  base.JobState
	pollErr    error

	cancelCtx    context.Context
	cancelHandle bigquery.JobHandle
	cancelErr    error
}

func (d *recordingDriver) SubmitJob(_ context.Context, req bigquery.SubmitRequest) (bigquery.JobHandle, error) {
	d.submitReq = req
	return d.submitHandle, d.submitErr
}

func (d *recordingDriver) PollJob(_ context.Context, h bigquery.JobHandle) (base.JobState, error) {
	d.pollHandle = h
	return d.pollState, d.pollErr
}

func (d *recordingDriver) CancelJob(ctx context.Context, h bigquery.JobHandle) error {
	d.cancelCtx = ctx
	d.cancelHandle = h
	return d.cancelErr
}

func (d *recordingDriver) DryRun(_ context.Context, _ bigquery.SubmitRequest) (bigquery.DryRunResult, error) {
	return bigquery.DryRunResult{}, nil
}

func (d *recordingDriver) StreamingInsert(_ context.Context, _ bigquery.TableRef, _ []bigquery.Row) error {
	return nil
}

func (d *recordingDriver) FetchChunk(_ context.Context, _ bigquery.JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{}, nil
}

func (d *recordingDriver) Close() error { return nil }

var _ bigquery.Driver = (*recordingDriver)(nil)

func newTestConfig() bigquery.Config {
	return bigquery.Config{
		Project:             "cfg-project",
		Dataset:             "cfg-dataset",
		Location:            "US",
		Auth:                bigquery.AuthWorkloadIdentity,
		DefaultQueryTimeout: 30 * time.Second,
	}
}

func TestOpsSubmitComputesDeadlineFromContext(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{submitHandle: bigquery.JobHandle{JobID: "j-1"}}
	cfg := newTestConfig()
	cfg.DefaultQueryTimeout = 30 * time.Second
	o, err := bigquery.NewOpsForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	expected := time.Now().Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), expected)
	defer cancel()

	if _, err := o.Submitter().Submit(ctx, base.Query{SQL: "select 1"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	delta := drv.submitReq.Deadline.Sub(expected)
	if delta < 0 {
		delta = -delta
	}
	if delta > 100*time.Millisecond {
		t.Fatalf("Deadline = %v, want within 100ms of %v (delta %v)",
			drv.submitReq.Deadline, expected, delta)
	}
}

func TestOpsSubmitFallsBackToDefaultQueryTimeout(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{submitHandle: bigquery.JobHandle{JobID: "j-2"}}
	cfg := newTestConfig()
	cfg.DefaultQueryTimeout = 42 * time.Second
	o, err := bigquery.NewOpsForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	before := time.Now()
	if _, err := o.Submitter().Submit(context.Background(), base.Query{SQL: "select 1"}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	after := time.Now()

	wantLow := before.Add(42 * time.Second).Add(-1 * time.Second)
	wantHigh := after.Add(42 * time.Second).Add(1 * time.Second)
	got := drv.submitReq.Deadline
	if got.Before(wantLow) || got.After(wantHigh) {
		t.Fatalf("Deadline = %v, want in [%v, %v]", got, wantLow, wantHigh)
	}
}

func TestOpsSubmitForwardsFields(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{submitHandle: bigquery.JobHandle{JobID: "j-3"}}
	cfg := newTestConfig()
	o, err := bigquery.NewOpsForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	q := base.Query{
		SQL:     "select * from t",
		Project: "query-project",
		Labels:  map[string]string{"team": "data"},
		Parameters: []core.Parameter{
			{Name: "p1", Value: 42},
		},
	}
	if _, err := o.Submitter().Submit(context.Background(), q); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	if drv.submitReq.SQL != q.SQL {
		t.Errorf("SQL = %q, want %q", drv.submitReq.SQL, q.SQL)
	}
	if drv.submitReq.Project != q.Project {
		t.Errorf("Project = %q, want %q (from Query.Project)",
			drv.submitReq.Project, q.Project)
	}
	if drv.submitReq.Dataset != cfg.Dataset {
		t.Errorf("Dataset = %q, want %q (from Config.Dataset)",
			drv.submitReq.Dataset, cfg.Dataset)
	}
	if v, ok := drv.submitReq.Labels["team"]; !ok || v != "data" {
		t.Errorf("Labels = %v, want {team:data}", drv.submitReq.Labels)
	}
	if len(drv.submitReq.Parameters) != 1 || drv.submitReq.Parameters[0].Name != "p1" {
		t.Errorf("Parameters = %+v, want [{Name:p1 ...}]", drv.submitReq.Parameters)
	}
}

func TestOpsSubmitProjectFallsBackToConfig(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{submitHandle: bigquery.JobHandle{JobID: "j-4"}}
	cfg := newTestConfig()
	cfg.Project = "config-project"
	o, err := bigquery.NewOpsForTest(drv, cfg)
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	q := base.Query{SQL: "select 1"}
	if _, err := o.Submitter().Submit(context.Background(), q); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	if drv.submitReq.Project != cfg.Project {
		t.Fatalf("Project = %q, want %q (from Config.Project)",
			drv.submitReq.Project, cfg.Project)
	}
}

func TestOpsSubmitWrapsDriverError(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	drv := &recordingDriver{submitErr: boom}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	_, gotErr := o.Submitter().Submit(context.Background(), base.Query{SQL: "x"})
	if gotErr == nil {
		t.Fatal("Submit: want error, got nil")
	}
	if !strings.Contains(gotErr.Error(), "submit") {
		t.Errorf("error %q missing 'submit' prefix", gotErr.Error())
	}
	if !errors.Is(gotErr, boom) {
		t.Errorf("errors.Is(err, boom) = false; err = %v", gotErr)
	}
}

func TestOpsSubmitReturnsBaseJobHandle(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{submitHandle: bigquery.JobHandle{JobID: "j-ret"}}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	h, err := o.Submitter().Submit(context.Background(), base.Query{SQL: "x"})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if h == nil {
		t.Fatal("returned handle is nil")
	}
	if h.ID() != "j-ret" {
		t.Fatalf("h.ID() = %q, want %q", h.ID(), "j-ret")
	}
	var _ base.JobHandle = h
}

func TestOpsPollDelegates(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{pollState: base.JobRunning}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	got, err := o.Poller().Poll(context.Background(), bigquery.JobHandle{JobID: "j-p"})
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if got != base.JobRunning {
		t.Fatalf("Poll state = %v, want %v", got, base.JobRunning)
	}
	if drv.pollHandle.JobID != "j-p" {
		t.Fatalf("Poll forwarded handle = %+v, want JobID=j-p", drv.pollHandle)
	}
}

func TestOpsPollWrapsDriverError(t *testing.T) {
	t.Parallel()

	pollFail := errors.New("poll-fail")
	drv := &recordingDriver{pollErr: pollFail}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	_, gotErr := o.Poller().Poll(context.Background(), bigquery.JobHandle{JobID: "x"})
	if gotErr == nil {
		t.Fatal("Poll: want error, got nil")
	}
	if !strings.Contains(gotErr.Error(), "poll") {
		t.Errorf("error %q missing 'poll' prefix", gotErr.Error())
	}
	if !errors.Is(gotErr, pollFail) {
		t.Errorf("errors.Is(err, pollFail) = false; err = %v", gotErr)
	}
}

func TestOpsCancelUsesBackgroundContext(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	callerCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := o.Canceller().Cancel(callerCtx, bigquery.JobHandle{JobID: "j-c"}); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	if drv.cancelCtx == nil {
		t.Fatal("driver received nil ctx")
	}
	if _, hasDeadline := drv.cancelCtx.Deadline(); hasDeadline {
		t.Errorf("driver ctx has deadline; ops must use a fresh background ctx")
	}
	select {
	case <-drv.cancelCtx.Done():
		t.Errorf("driver ctx is already Done; ops must use a fresh background ctx")
	default:
	}
	if drv.cancelHandle.JobID != "j-c" {
		t.Errorf("cancel forwarded handle = %+v, want JobID=j-c", drv.cancelHandle)
	}
}

func TestOpsCancelWrapsDriverError(t *testing.T) {
	t.Parallel()

	cancelFail := errors.New("cancel-fail")
	drv := &recordingDriver{cancelErr: cancelFail}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	gotErr := o.Canceller().Cancel(context.Background(), bigquery.JobHandle{JobID: "x"})
	if gotErr == nil {
		t.Fatal("Cancel: want error, got nil")
	}
	if !strings.Contains(gotErr.Error(), "cancel") {
		t.Errorf("error %q missing 'cancel' prefix", gotErr.Error())
	}
	if !errors.Is(gotErr, cancelFail) {
		t.Errorf("errors.Is(err, cancelFail) = false; err = %v", gotErr)
	}
}

func TestOpsNilDriverRejected(t *testing.T) {
	t.Parallel()
	o, err := bigquery.NewOpsForTest(nil, newTestConfig())
	if err == nil {
		t.Fatalf("NewOpsForTest(nil): want error, got ops %+v", o)
	}
}

func TestOpsWrappedSeamGetters(t *testing.T) {
	t.Parallel()

	drv := &recordingDriver{
		submitHandle: bigquery.JobHandle{JobID: "j-seams"},
		pollState:    base.JobSucceeded,
	}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	sub := o.Submitter()
	if sub == nil {
		t.Fatal("Submitter() returned nil")
	}
	if _, err := sub.Submit(context.Background(), base.Query{SQL: "x"}); err != nil {
		t.Fatalf("Submit via Submitter(): %v", err)
	}
	if drv.submitReq.SQL != "x" {
		t.Errorf("driver did not receive submit through Submitter() getter")
	}

	pol := o.Poller()
	if pol == nil {
		t.Fatal("Poller() returned nil")
	}
	state, err := pol.Poll(context.Background(), bigquery.JobHandle{JobID: "h"})
	if err != nil || state != base.JobSucceeded {
		t.Errorf("Poll via Poller() = (%v, %v), want (JobSucceeded, nil)", state, err)
	}

	can := o.Canceller()
	if can == nil {
		t.Fatal("Canceller() returned nil")
	}
	if err := can.Cancel(context.Background(), bigquery.JobHandle{JobID: "h"}); err != nil {
		t.Errorf("Cancel via Canceller(): %v", err)
	}
	if drv.cancelHandle.JobID != "h" {
		t.Errorf("driver did not receive cancel through Canceller() getter")
	}
}

func TestOpsInterfaceConformance(t *testing.T) {
	t.Parallel()
	drv := &recordingDriver{}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}
	var _ base.Submitter = o.Submitter()
	var _ base.Poller = o.Poller()
	var _ base.Canceller = o.Canceller()
}

type foreignHandle struct{}

func (foreignHandle) ID() string     { return "foreign-id" }
func (foreignHandle) Source() string { return "other" }

func TestOpsRejectsForeignJobHandleOnPoll(t *testing.T) {
	t.Parallel()
	drv := &recordingDriver{}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	_, gotErr := o.Poller().Poll(context.Background(), foreignHandle{})
	if gotErr == nil {
		t.Fatal("Poll(foreign): want error, got nil")
	}
	msg := gotErr.Error()
	if !strings.Contains(msg, "foreign") && !strings.Contains(msg, "type") {
		t.Errorf("error %q missing 'foreign' or 'type' marker", msg)
	}
}

func TestOpsRejectsForeignJobHandleOnCancel(t *testing.T) {
	t.Parallel()
	drv := &recordingDriver{}
	o, err := bigquery.NewOpsForTest(drv, newTestConfig())
	if err != nil {
		t.Fatalf("NewOpsForTest: %v", err)
	}

	gotErr := o.Canceller().Cancel(context.Background(), foreignHandle{})
	if gotErr == nil {
		t.Fatal("Cancel(foreign): want error, got nil")
	}
	msg := gotErr.Error()
	if !strings.Contains(msg, "foreign") && !strings.Contains(msg, "type") {
		t.Errorf("error %q missing 'foreign' or 'type' marker", msg)
	}
	if drv.cancelCtx != nil {
		t.Errorf("driver Cancel was reached despite foreign handle")
	}
}
