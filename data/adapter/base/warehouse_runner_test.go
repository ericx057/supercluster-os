package base_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeClock struct {
	mu     sync.Mutex
	sleeps []time.Duration
	now    time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sleeps = append(c.sleeps, d)
	c.now = c.now.Add(d)
}

func (c *fakeClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	cp := make([]time.Duration, len(c.sleeps))
	copy(cp, c.sleeps)
	return cp
}

type scriptedPoller struct {
	mu     sync.Mutex
	calls  int
	states []base.JobState
	errs   []error
	before func(call int)
}

func (p *scriptedPoller) Poll(_ context.Context, _ base.JobHandle) (base.JobState, error) {
	p.mu.Lock()
	idx := p.calls
	p.calls++
	p.mu.Unlock()
	if p.before != nil {
		p.before(idx)
	}
	if idx >= len(p.states) {
		idx = len(p.states) - 1
	}
	return p.states[idx], p.errs[idx]
}

func (p *scriptedPoller) Calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func newRunnerAdapter(t *testing.T, sub base.Submitter, pol base.Poller, est base.Estimator, can base.Canceller) *base.WarehouseAdapter {
	t.Helper()
	if sub == nil {
		sub = &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	}
	if est == nil {
		est = &fakeEstimator{est: base.Estimate{BytesScanned: 100}}
	}
	if can == nil {
		can = &fakeCanceller{}
	}
	w, err := base.NewWarehouseAdapter(newTestBase(t), base.Hooks{
		Submitter:    sub,
		Poller:       pol,
		Estimator:    est,
		Canceller:    can,
		ChunkFetcher: &fakeChunkFetcher{},
	})
	if err != nil {
		t.Fatalf("NewWarehouseAdapter: %v", err)
	}
	return w
}

func runOptsFast(c base.RunClock) base.RunOptions {
	return base.RunOptions{
		InitialPollInterval: time.Millisecond,
		MaxPollInterval:     8 * time.Millisecond,
		Clock:               c,
	}
}

func TestRunQuery_HappyPath(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{
		states: []base.JobState{base.JobRunning, base.JobSucceeded},
		errs:   []error{nil, nil},
	}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 100}}
	can := &fakeCanceller{}
	w := newRunnerAdapter(t, sub, pol, est, can)

	clk := &fakeClock{}
	opts := runOptsFast(clk)
	opts.CostCap = base.CostCap{BytesMax: 1000}

	h, err := w.RunQuery(context.Background(), base.Query{SQL: "select 1"}, opts)
	if err != nil {
		t.Fatalf("RunQuery err: %v", err)
	}
	if h == nil || h.ID() != "job-1" {
		t.Errorf("RunQuery handle = %v, want job-1", h)
	}
	if sub.n != 1 {
		t.Errorf("submitCalls = %d, want 1", sub.n)
	}
	if pol.Calls() != 2 {
		t.Errorf("pollCalls = %d, want 2", pol.Calls())
	}
	if can.n != 0 {
		t.Errorf("cancelCalls = %d, want 0", can.n)
	}
}

func TestRunQuery_CostCap_BytesExceeded(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobSucceeded}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 2000}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := runOptsFast(clk)
	opts.CostCap = base.CostCap{BytesMax: 1000}

	h, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery cost-cap-exceeded returned nil error")
	}
	if h != nil {
		t.Errorf("RunQuery returned handle %v on cost-cap reject, want nil", h)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err type = %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TOO_EXPENSIVE {
		t.Errorf("err code = %v, want QUERY_TOO_EXPENSIVE", ce.Code)
	}
	msg := err.Error()
	if !strings.Contains(msg, "2000") || !strings.Contains(msg, "1000") {
		t.Errorf("err message = %q, want mention of 2000 and 1000", msg)
	}
	if sub.n != 0 {
		t.Errorf("submitCalls = %d, want 0 on cost-cap reject", sub.n)
	}
}

func TestRunQuery_CostCap_CreditsExceeded(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobSucceeded}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{Credits: 15.0}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := runOptsFast(clk)
	opts.CostCap = base.CostCap{CreditsMax: 10.0}

	_, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery credits-cap returned nil error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err type = %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TOO_EXPENSIVE {
		t.Errorf("err code = %v, want QUERY_TOO_EXPENSIVE", ce.Code)
	}
	if sub.n != 0 {
		t.Errorf("submitCalls = %d, want 0", sub.n)
	}
}

func TestRunQuery_CostCap_ZeroUnbounded(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobSucceeded}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1 << 50, Credits: 1e9}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := runOptsFast(clk)

	h, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err != nil {
		t.Fatalf("RunQuery with zero cap should proceed; got err: %v", err)
	}
	if h == nil {
		t.Fatal("RunQuery returned nil handle")
	}
	if sub.n != 1 {
		t.Errorf("submitCalls = %d, want 1", sub.n)
	}
}

func TestRunQuery_EstimatorError(t *testing.T) {
	t.Parallel()
	cause := errors.New("estimator-down")
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobSucceeded}, errs: []error{nil}}
	est := &fakeEstimator{err: cause}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := runOptsFast(clk)
	opts.CostCap = base.CostCap{BytesMax: 1000}

	_, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery estimator-error returned nil error")
	}
	if !errors.Is(err, cause) {
		t.Errorf("errors.Is(err, cause) = false, want true; err=%v", err)
	}
	if sub.n != 0 {
		t.Errorf("submitCalls = %d, want 0", sub.n)
	}
}

func TestRunQuery_SubmitError(t *testing.T) {
	t.Parallel()
	cause := errors.New("submit-down")
	sub := &fakeSubmitter{err: cause}
	pol := &scriptedPoller{states: []base.JobState{base.JobSucceeded}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	can := &fakeCanceller{}
	w := newRunnerAdapter(t, sub, pol, est, can)

	clk := &fakeClock{}
	opts := runOptsFast(clk)
	opts.CostCap = base.CostCap{BytesMax: 1000}

	_, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery submit-error returned nil error")
	}
	if !errors.Is(err, cause) {
		t.Errorf("errors.Is(err, cause) = false, want true; err=%v", err)
	}
	if pol.Calls() != 0 {
		t.Errorf("pollCalls = %d, want 0 on submit-error", pol.Calls())
	}
	if can.n != 0 {
		t.Errorf("cancelCalls = %d, want 0 on submit-error", can.n)
	}
}

func TestRunQuery_PollErrorMidLoop(t *testing.T) {
	t.Parallel()
	cause := errors.New("poll-down")
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{
		states: []base.JobState{base.JobRunning, base.JobRunning},
		errs:   []error{nil, cause},
	}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	can := &fakeCanceller{}
	w := newRunnerAdapter(t, sub, pol, est, can)

	clk := &fakeClock{}
	opts := runOptsFast(clk)

	_, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery poll-error returned nil error")
	}
	if !errors.Is(err, cause) {
		t.Errorf("errors.Is(err, cause) = false, want true; err=%v", err)
	}
	if can.n != 1 {
		t.Errorf("cancelCalls = %d, want 1 (best-effort cancel on poll error)", can.n)
	}
}

func TestRunQuery_CtxCancelBeforeSubmit(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobSucceeded}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	clk := &fakeClock{}
	opts := runOptsFast(clk)

	_, err := w.RunQuery(ctx, base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery with cancelled ctx returned nil error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if sub.n != 0 {
		t.Errorf("submitCalls = %d, want 0 when ctx cancelled before submit", sub.n)
	}
}

func TestRunQuery_CtxCancelDuringPoll(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	ctx, cancel := context.WithCancel(context.Background())

	pol := &scriptedPoller{
		states: []base.JobState{base.JobRunning, base.JobRunning},
		errs:   []error{nil, nil},
		before: func(call int) {
			if call == 1 {
				cancel()
			}
		},
	}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	can := &fakeCanceller{}
	w := newRunnerAdapter(t, sub, pol, est, can)

	clk := &fakeClock{}
	opts := runOptsFast(clk)

	_, err := w.RunQuery(ctx, base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery with mid-poll cancel returned nil error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if can.n != 1 {
		t.Errorf("cancelCalls = %d, want 1 (best-effort cancel)", can.n)
	}
}

func TestRunQuery_BoundedBackoff(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-1", src: "bq"}}
	pol := &scriptedPoller{
		states: []base.JobState{
			base.JobRunning, base.JobRunning, base.JobRunning,
			base.JobRunning, base.JobRunning, base.JobSucceeded,
		},
		errs: []error{nil, nil, nil, nil, nil, nil},
	}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := base.RunOptions{
		InitialPollInterval: 1 * time.Millisecond,
		MaxPollInterval:     8 * time.Millisecond,
		Clock:               clk,
	}

	if _, err := w.RunQuery(context.Background(), base.Query{}, opts); err != nil {
		t.Fatalf("RunQuery err: %v", err)
	}

	sleeps := clk.Sleeps()
	if len(sleeps) != 5 {
		t.Fatalf("sleeps count = %d, want 5; got %v", len(sleeps), sleeps)
	}
	want := []time.Duration{
		1 * time.Millisecond,
		2 * time.Millisecond,
		4 * time.Millisecond,
		8 * time.Millisecond,
		8 * time.Millisecond,
	}
	for i, w := range want {
		if sleeps[i] != w {
			t.Errorf("sleeps[%d] = %v, want %v (all=%v)", i, sleeps[i], w, sleeps)
		}
	}
	for i, s := range sleeps {
		if s > opts.MaxPollInterval {
			t.Errorf("sleeps[%d] = %v exceeds MaxPollInterval %v", i, s, opts.MaxPollInterval)
		}
	}
}

func TestRunQuery_JobFailedTerminal(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-XYZ", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobFailed}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := runOptsFast(clk)

	_, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery with JobFailed returned nil error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err type = %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if !strings.Contains(err.Error(), "job-XYZ") {
		t.Errorf("err message = %q, want mention of job id job-XYZ", err.Error())
	}
}

func TestRunQuery_JobCancelledTerminal(t *testing.T) {
	t.Parallel()
	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-CC", src: "bq"}}
	pol := &scriptedPoller{states: []base.JobState{base.JobCancelled}, errs: []error{nil}}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	w := newRunnerAdapter(t, sub, pol, est, nil)

	clk := &fakeClock{}
	opts := runOptsFast(clk)

	_, err := w.RunQuery(context.Background(), base.Query{}, opts)
	if err == nil {
		t.Fatal("RunQuery with JobCancelled returned nil error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err type = %T, want *core.Error", err)
	}
	if ce.Code != core.CONTEXT_CANCELED {
		t.Errorf("err code = %v, want CONTEXT_CANCELED", ce.Code)
	}
	if !strings.Contains(err.Error(), "job-CC") {
		t.Errorf("err message = %q, want mention of job id job-CC", err.Error())
	}
}

type blockingCanceller struct {
	release chan struct{}
	mu      sync.Mutex
	calls   int
	gotErr  error
}

func (b *blockingCanceller) Cancel(ctx context.Context, _ base.JobHandle) error {
	b.mu.Lock()
	b.calls++
	b.mu.Unlock()
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		b.mu.Lock()
		b.gotErr = ctx.Err()
		b.mu.Unlock()
		return ctx.Err()
	}
}

func TestRunQuery_BlockingCancelerDoesNotStall(t *testing.T) {
	t.Parallel()

	sub := &fakeSubmitter{h: fakeJobHandle{id: "job-stall", src: "bq"}}
	ctx, cancel := context.WithCancel(context.Background())
	pol := &scriptedPoller{
		states: []base.JobState{base.JobRunning, base.JobRunning},
		errs:   []error{nil, nil},
		before: func(call int) {
			if call == 1 {
				cancel()
			}
		},
	}
	est := &fakeEstimator{est: base.Estimate{BytesScanned: 1}}
	can := &blockingCanceller{release: make(chan struct{})}
	w := newRunnerAdapter(t, sub, pol, est, can)

	opts := base.RunOptions{
		InitialPollInterval: time.Millisecond,
		MaxPollInterval:     8 * time.Millisecond,
		Clock:               realRunClockShim{},
	}

	done := make(chan error, 1)
	go func() {
		_, err := w.RunQuery(ctx, base.Query{}, opts)
		done <- err
	}()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("RunQuery err = %v, want context.Canceled", err)
		}
		can.mu.Lock()
		calls := can.calls
		gotErr := can.gotErr
		can.mu.Unlock()
		if calls != 1 {
			t.Errorf("Canceller calls = %d, want 1", calls)
		}
		if !errors.Is(gotErr, context.DeadlineExceeded) {
			t.Errorf("Canceller ctx err = %v, want context.DeadlineExceeded", gotErr)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("RunQuery did not return within cleanupCancelTimeout+slack; cancelBestEffort failed to bound the Canceller deadline")
	}

	close(can.release)
}

type realRunClockShim struct{}

func (realRunClockShim) Now() time.Time        { return time.Now() }
func (realRunClockShim) Sleep(d time.Duration) { time.Sleep(d) }

func TestNextInterval_OverflowGuard(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		current time.Duration
		max     time.Duration
		want    time.Duration
	}{
		{
			name:    "doubles below max",
			current: 1 * time.Millisecond,
			max:     4 * time.Millisecond,
			want:    2 * time.Millisecond,
		},
		{
			name:    "already at max stays at max",
			current: 4 * time.Millisecond,
			max:     4 * time.Millisecond,
			want:    4 * time.Millisecond,
		},
		{
			name:    "current greater than max-half clamps",
			current: 3 * time.Millisecond,
			max:     4 * time.Millisecond,
			want:    4 * time.Millisecond,
		},
		{
			name:    "overflow guard near math.MaxInt64",
			current: time.Duration(math.MaxInt64/2 + 1),
			max:     time.Duration(math.MaxInt64),
			want:    time.Duration(math.MaxInt64),
		},
		{
			name:    "current at math.MaxInt64 stays at max",
			current: time.Duration(math.MaxInt64),
			max:     time.Duration(math.MaxInt64),
			want:    time.Duration(math.MaxInt64),
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := base.NextIntervalForTest(tc.current, tc.max)
			if got != tc.want {
				t.Errorf("nextInterval(%v, %v) = %v, want %v", tc.current, tc.max, got, tc.want)
			}
			if got < 0 {
				t.Errorf("nextInterval(%v, %v) = %v < 0; overflow guard failed", tc.current, tc.max, got)
			}
		})
	}
}
