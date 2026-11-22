package policy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestApprovalsBranch_RequestApproval_NilService_Errors(t *testing.T) {
	b := &ApprovalBridgeImpl{clock: NewFakeClock(time.Now()), defaultExpiry: DefaultApprovalExpiry}
	_, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err == nil {
		t.Fatalf("RequestApproval with nil service must error")
	}
}

func TestApprovalsBranch_Decide_NilService_Errors(t *testing.T) {
	b := &ApprovalBridgeImpl{clock: NewFakeClock(time.Now()), defaultExpiry: DefaultApprovalExpiry}
	if err := b.Decide(context.Background(), "id", "op", "approved", ""); err == nil {
		t.Fatalf("Decide with nil service must error")
	}
}

func TestApprovalsBranch_SweepExpired_NilService_Errors(t *testing.T) {
	b := &ApprovalBridgeImpl{clock: NewFakeClock(time.Now()), defaultExpiry: DefaultApprovalExpiry}
	if _, err := b.SweepExpired(context.Background()); err == nil {
		t.Fatalf("SweepExpired with nil service must error")
	}
}

func TestApprovalsBranch_NewApprovalBridge_NilClock_Fallback(t *testing.T) {
	svc := newFakeConsole(time.Now)
	b := NewApprovalBridge(svc, nil)
	if b.clock == nil {
		t.Fatalf("clock must be non-nil after fallback")
	}
}

func TestApprovalsBranch_WithApprovalExpiry_OverridesDefault(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	b := NewApprovalBridge(svc, clk, WithApprovalExpiry(30*time.Minute))
	if _, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil); err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	want := clk.Now().Add(30 * time.Minute)
	if got := svc.lastSubmissionExpiry(); !got.Equal(want) {
		t.Fatalf("expiry = %v, want %v", got, want)
	}
}

func TestApprovalsBranch_RequestApproval_ConsoleError_Wraps(t *testing.T) {
	boom := errors.New("console offline")
	clk := NewFakeClock(time.Now())
	svc := newFakeConsole(clk.Now)
	svc.submitErr = boom
	b := NewApprovalBridge(svc, clk)
	_, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err == nil {
		t.Fatalf("RequestApproval must surface console error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want wrapped %v", err, boom)
	}
}

func TestApprovalsBranch_Decide_ConsoleError_Wraps(t *testing.T) {
	clk := NewFakeClock(time.Now())
	svc := newFakeConsole(clk.Now)
	b := NewApprovalBridge(svc, clk)
	err := b.Decide(context.Background(), "no-such-id", "op", "approved", "")
	if err == nil {
		t.Fatalf("Decide on unknown id must error")
	}
}

func TestApprovalsBranch_Decide_DropsPendingEntry(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	sink := &approvalTimeoutSink{}
	b := NewApprovalBridge(svc, clk, WithApprovalAuditSink(sink))

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	if err := b.Decide(context.Background(), id, "alice@op", "approved", ""); err != nil {
		t.Fatalf("Decide: %v", err)
	}
	clk.Advance(2 * time.Hour)
	if _, err := b.SweepExpired(context.Background()); err != nil {
		t.Fatalf("SweepExpired: %v", err)
	}
	for _, ev := range sink.snapshot() {
		if ev.Reason == ReasonApprovalTimeout {
			t.Fatalf("APPROVAL_TIMEOUT fired after Decide; sweep should have skipped %q", ev.ApprovalID)
		}
	}
}

func TestApprovalsBranch_SweepExpired_NilAuditSink_NoPanic(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	b := NewApprovalBridge(svc, clk)
	if _, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil); err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	clk.Advance(2 * time.Hour)
	if _, err := b.SweepExpired(context.Background()); err != nil {
		t.Fatalf("SweepExpired: %v", err)
	}
}

func TestApprovalsBranch_DecisionOutcomeReason_AllBranches(t *testing.T) {
	cases := []struct {
		decision string
		outcome  Outcome
		reason   DenyReason
	}{
		{"approved", OutcomeAllow, ""},
		{"rejected", OutcomeDeny, ReasonRoleDeny},
		{"more_info", OutcomeApprovalRequired, ""},
	}
	for _, c := range cases {
		if got := decisionOutcome(c.decision); got != c.outcome {
			t.Errorf("decisionOutcome(%q) = %v, want %v", c.decision, got, c.outcome)
		}
		if got := decisionReason(c.decision); got != c.reason {
			t.Errorf("decisionReason(%q) = %q, want %q", c.decision, got, c.reason)
		}
	}
}

func TestApprovalsBranch_SweepExpired_ConsoleError_Wraps(t *testing.T) {
	clk := NewFakeClock(time.Now())
	svc := &errorSweepConsole{err: errors.New("sweep failed")}
	b := NewApprovalBridge(svc, clk)
	_, err := b.SweepExpired(context.Background())
	if err == nil {
		t.Fatalf("SweepExpired must surface console error")
	}
}

type errorSweepConsole struct {
	err error
}

func (e *errorSweepConsole) Submit(_ context.Context, _ ApprovalSubmission) (string, error) {
	return "", nil
}

func (e *errorSweepConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }

func (e *errorSweepConsole) DecideResolved(_ context.Context, _, _ string, _ Resolution) error {
	return nil
}

func (e *errorSweepConsole) SweepExpired(_ context.Context) (int, error) { return 0, e.err }
