package snowflake

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeDriver struct {
	mu sync.Mutex

	submitCalls  atomic.Int64
	pollCalls    atomic.Int64
	cancelCalls  atomic.Int64
	estimateCals atomic.Int64
	chunkCalls   atomic.Int64

	lastSubmit SubmitRequest

	submitResp SubmitResponse
	submitErr  error
	pollState  base.JobState
	pollErr    error
	cancelErr  error
	estResp    CreditsEstimate
	estErr     error
	chunkResp  base.Chunk
	chunkErr   error

	onSubmit func(ctx context.Context, req SubmitRequest)
}

func (f *fakeDriver) SubmitJob(ctx context.Context, req SubmitRequest) (SubmitResponse, error) {
	f.submitCalls.Add(1)
	f.mu.Lock()
	f.lastSubmit = req
	hook := f.onSubmit
	resp := f.submitResp
	err := f.submitErr
	f.mu.Unlock()
	if hook != nil {
		hook(ctx, req)
	}
	if err != nil {
		return SubmitResponse{}, err
	}
	return resp, nil
}

func (f *fakeDriver) PollJob(_ context.Context, _ JobHandle) (base.JobState, error) {
	f.pollCalls.Add(1)
	return f.pollState, f.pollErr
}

func (f *fakeDriver) CancelJob(_ context.Context, _ JobHandle) error {
	f.cancelCalls.Add(1)
	return f.cancelErr
}

func (f *fakeDriver) EstimateCredits(_ context.Context, _ SubmitRequest) (CreditsEstimate, error) {
	f.estimateCals.Add(1)
	return f.estResp, f.estErr
}

func (f *fakeDriver) FetchChunk(_ context.Context, _ JobHandle, _ string) (base.Chunk, error) {
	f.chunkCalls.Add(1)
	return f.chunkResp, f.chunkErr
}

type recordingProbe struct {
	mu     sync.Mutex
	events []resumeEvent
}

type resumeEvent struct {
	source        string
	warehouseName string
}

func (p *recordingProbe) NotifyResume(_ context.Context, source string, warehouseName string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, resumeEvent{source: source, warehouseName: warehouseName})
}

func (p *recordingProbe) snapshot() []resumeEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]resumeEvent, len(p.events))
	copy(out, p.events)
	return out
}

func newTestOps(t *testing.T, fd *fakeDriver, probe warehouseResumeProbe) *ops {
	t.Helper()
	cfg := Config{
		Account: "acme", User: "svc", Warehouse: "compute_wh", Role: "r",
		Database: "d", Schema: "s", Auth: AuthOAuth, OAuthTokenSource: "env://T",
	}
	cfg = cfg.WithDefaults()
	o, err := newOps(fd, cfg, probe, "snowflake_prod")
	if err != nil {
		t.Fatalf("newOps: %v", err)
	}
	return o
}

func TestNewOps_RejectsNilDriver(t *testing.T) {
	_, err := newOps(nil, Config{}, &recordingProbe{}, "x")
	if err == nil {
		t.Fatalf("expected nil-driver rejection")
	}
}

func TestNewOps_RejectsNilProbe(t *testing.T) {
	_, err := newOps(&fakeDriver{}, Config{}, nil, "x")
	if err == nil {
		t.Fatalf("expected nil-probe rejection")
	}
}

func TestOps_SubmitHappyPath(t *testing.T) {
	fd := &fakeDriver{submitResp: SubmitResponse{Handle: JobHandle{QueryID: "q1"}, WarehouseName: "compute_wh"}}
	probe := &recordingProbe{}
	o := newTestOps(t, fd, probe)
	h, err := o.Submit(context.Background(), base.Query{SQL: "SELECT 1"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if h.ID() != "q1" || h.Source() != "snowflake" {
		t.Fatalf("handle = %+v", h)
	}
	if fd.submitCalls.Load() != 1 {
		t.Fatalf("submitCalls = %d", fd.submitCalls.Load())
	}
	if got := probe.snapshot(); len(got) != 0 {
		t.Fatalf("probe should not fire when WarehouseResumed=false, got %+v", got)
	}
}

func TestOps_SubmitPropagatesDeadline(t *testing.T) {
	fd := &fakeDriver{submitResp: SubmitResponse{Handle: JobHandle{QueryID: "q"}}}
	o := newTestOps(t, fd, &recordingProbe{})
	deadline := time.Now().Add(250 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if _, err := o.Submit(ctx, base.Query{SQL: "SELECT 1"}); err != nil {
		t.Fatalf("submit: %v", err)
	}
	if fd.lastSubmit.Deadline.IsZero() {
		t.Fatalf("Deadline not propagated")
	}
	if diff := fd.lastSubmit.Deadline.Sub(deadline); diff < -time.Millisecond || diff > time.Millisecond {
		t.Fatalf("Deadline drift = %v", diff)
	}
}

func TestOps_SubmitInheritsConfigDefaults(t *testing.T) {
	fd := &fakeDriver{submitResp: SubmitResponse{Handle: JobHandle{QueryID: "q"}}}
	probe := &recordingProbe{}
	cfg := Config{
		Account: "acme", User: "svc", Warehouse: "compute_wh", Role: "r",
		Database: "d", Schema: "s", Auth: AuthOAuth, OAuthTokenSource: "env://T",
		DefaultQueryTimeout: 30 * time.Second,
	}.WithDefaults()
	o, err := newOps(fd, cfg, probe, "src")
	if err != nil {
		t.Fatalf("newOps: %v", err)
	}
	before := time.Now()
	if _, err := o.Submit(context.Background(), base.Query{SQL: "SELECT 1"}); err != nil {
		t.Fatalf("submit: %v", err)
	}
	got := fd.lastSubmit.Deadline.Sub(before)
	if got < 29*time.Second || got > 31*time.Second {
		t.Fatalf("derived deadline offset = %v, want ≈30s", got)
	}
}

func TestOps_SubmitErrorPropagatedAndTranslated(t *testing.T) {
	fd := &fakeDriver{submitErr: context.DeadlineExceeded}
	o := newTestOps(t, fd, &recordingProbe{})
	_, err := o.Submit(context.Background(), base.Query{SQL: "SELECT 1"})
	if err == nil {
		t.Fatalf("expected error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("got %v, want core.QUERY_TIMEOUT", err)
	}
}

func TestOps_SubmitPreservesPreExistingCoreError(t *testing.T) {
	want := core.New(core.PERMISSION_DENIED, "denied")
	fd := &fakeDriver{submitErr: want}
	o := newTestOps(t, fd, &recordingProbe{})
	_, err := o.Submit(context.Background(), base.Query{SQL: "SELECT 1"})
	if err == nil {
		t.Fatalf("expected error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("got %v, want PERMISSION_DENIED preserved", err)
	}
}

func TestOps_PollMapsTerminal(t *testing.T) {
	fd := &fakeDriver{pollState: base.JobSucceeded}
	o := newTestOps(t, fd, &recordingProbe{})
	st, err := o.Poll(context.Background(), JobHandle{QueryID: "q"})
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if st != base.JobSucceeded {
		t.Fatalf("state = %v", st)
	}
}

func TestOps_PollErrorTranslated(t *testing.T) {
	fd := &fakeDriver{pollErr: context.DeadlineExceeded}
	o := newTestOps(t, fd, &recordingProbe{})
	_, err := o.Poll(context.Background(), JobHandle{QueryID: "q"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("got %v, want QUERY_TIMEOUT", err)
	}
}

func TestOps_PollForeignHandleRejected(t *testing.T) {
	type foreign struct{ base.JobHandle }
	o := newTestOps(t, &fakeDriver{}, &recordingProbe{})
	_, err := o.Poll(context.Background(), foreign{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("got %v, want INTERNAL_ERROR", err)
	}
}

func TestOps_CancelInvokesDriver(t *testing.T) {
	fd := &fakeDriver{}
	o := newTestOps(t, fd, &recordingProbe{})
	if err := o.Cancel(context.Background(), JobHandle{QueryID: "q"}); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if fd.cancelCalls.Load() != 1 {
		t.Fatalf("cancelCalls = %d", fd.cancelCalls.Load())
	}
}

func TestOps_CancelIdempotent(t *testing.T) {
	fd := &fakeDriver{}
	o := newTestOps(t, fd, &recordingProbe{})
	if err := o.Cancel(context.Background(), JobHandle{QueryID: "q"}); err != nil {
		t.Fatalf("first cancel: %v", err)
	}
	if err := o.Cancel(context.Background(), JobHandle{QueryID: "q"}); err != nil {
		t.Fatalf("second cancel: %v", err)
	}
	if fd.cancelCalls.Load() != 2 {
		t.Fatalf("cancelCalls = %d", fd.cancelCalls.Load())
	}
}

func TestOps_CancelRejectsForeignHandle(t *testing.T) {
	type foreign struct{ base.JobHandle }
	o := newTestOps(t, &fakeDriver{}, &recordingProbe{})
	err := o.Cancel(context.Background(), foreign{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("got %v, want INTERNAL_ERROR", err)
	}
}

func TestOps_SubmitInvokesWarehouseResumeProbe(t *testing.T) {
	fd := &fakeDriver{submitResp: SubmitResponse{Handle: JobHandle{QueryID: "q"}, WarehouseName: "warm_wh", WarehouseResumed: true}}
	probe := &recordingProbe{}
	o := newTestOps(t, fd, probe)
	if _, err := o.Submit(context.Background(), base.Query{SQL: "SELECT 1"}); err != nil {
		t.Fatalf("submit: %v", err)
	}
	got := probe.snapshot()
	if len(got) != 1 {
		t.Fatalf("probe events = %d, want 1", len(got))
	}
	if got[0].source != "snowflake_prod" || got[0].warehouseName != "warm_wh" {
		t.Fatalf("event = %+v", got[0])
	}
}

func TestOps_CancelErrorTranslated(t *testing.T) {
	fd := &fakeDriver{cancelErr: context.Canceled}
	o := newTestOps(t, &fakeDriver{cancelErr: nil}, &recordingProbe{})
	_ = fd
	if err := o.Cancel(context.Background(), JobHandle{QueryID: "q"}); err != nil {
		t.Fatalf("expected clean cancel")
	}
	fd2 := &fakeDriver{cancelErr: context.Canceled}
	o2 := newTestOps(t, fd2, &recordingProbe{})
	err := o2.Cancel(context.Background(), JobHandle{QueryID: "q"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CONTEXT_CANCELED {
		t.Fatalf("got %v, want CONTEXT_CANCELED", err)
	}
}

func TestOps_DefensiveParameterCopy(t *testing.T) {
	fd := &fakeDriver{submitResp: SubmitResponse{Handle: JobHandle{QueryID: "q"}}}
	o := newTestOps(t, fd, &recordingProbe{})
	original := []core.Parameter{{Name: "p"}}
	q := base.Query{SQL: "SELECT 1", Parameters: original}
	if _, err := o.Submit(context.Background(), q); err != nil {
		t.Fatalf("submit: %v", err)
	}
	if &fd.lastSubmit.Parameters[0] == &original[0] {
		t.Fatalf("Parameters slice shares backing array with caller")
	}
	if len(fd.lastSubmit.Parameters) > 0 {
		fd.lastSubmit.Parameters[0] = core.Parameter{Name: "mutated"}
		if original[0].Name == "mutated" {
			t.Fatalf("mutation leaked back to caller")
		}
	}
}

func TestOps_SubmitTranslatesGenericError(t *testing.T) {
	fd := &fakeDriver{submitErr: errors.New("driver exploded")}
	o := newTestOps(t, fd, &recordingProbe{})
	_, err := o.Submit(context.Background(), base.Query{SQL: "SELECT 1"})
	if err == nil {
		t.Fatalf("expected error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("got %v, want *core.Error wrapping", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if !strings.Contains(ce.Error(), "snowflake") {
		t.Fatalf("err = %q, want 'snowflake' prefix", ce.Error())
	}
}
