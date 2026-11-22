package policy

import (
	"context"
	"errors"
	"testing"
	"time"
)

type readerConsole struct {
	*fakeConsoleService
	readErr error
}

func (r readerConsole) Submission(_ context.Context, id string) (Caller, Operation, bool, error) {
	if r.readErr != nil {
		return Caller{}, Operation{}, false, r.readErr
	}
	for _, s := range r.snapshot() {
		if s.id == id && s.status == "pending" {
			return s.req.Caller, s.req.Op, true, nil
		}
	}
	return Caller{}, Operation{}, false, nil
}

func auditTestClock() *FakeClock {
	return NewFakeClock(time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC))
}

func TestApprovalAudit_FailedWriteBlocksDecision(t *testing.T) {
	for _, path := range []string{"decide", "resolved"} {
		t.Run(path, func(t *testing.T) {
			clk := auditTestClock()
			svc := newFakeConsole(clk.Now)
			var hooked error
			b := NewApprovalBridge(svc, clk,
				WithApprovalAuditSink(&errorSink{err: errors.New("disk full")}),
				WithApprovalSinkErrorHook(func(err error) { hooked = err }))
			id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
			if err != nil {
				t.Fatalf("RequestApproval: %v", err)
			}
			if path == "decide" {
				err = b.Decide(context.Background(), id, "alice@op", "approved", "")
			} else {
				err = b.DecideResolved(context.Background(), id, "alice@op", Resolution{Kind: ResolutionGrant})
			}
			if err == nil {
				t.Fatal("decision succeeded with a failed audit write")
			}
			if len(svc.decided) != 0 {
				t.Fatalf("console received %d decisions, want 0", len(svc.decided))
			}
			if hooked != nil {
				t.Fatalf("error hook fired (%v); the error must be returned instead", hooked)
			}
		})
	}
}

func TestApprovalAudit_RecordNamesRequestOnAnyReplica(t *testing.T) {
	for _, path := range []string{"decide", "resolved"} {
		t.Run(path, func(t *testing.T) {
			clk := auditTestClock()
			svc := readerConsole{fakeConsoleService: newFakeConsole(clk.Now)}
			submitter := NewApprovalBridge(svc, clk)
			id, _, err := submitter.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
			if err != nil {
				t.Fatalf("RequestApproval: %v", err)
			}
			sink := &approvalTimeoutSink{}
			decider := NewApprovalBridge(svc, clk, WithApprovalAuditSink(sink))
			if path == "decide" {
				err = decider.Decide(context.Background(), id, "alice@op", "approved", "")
			} else {
				err = decider.DecideResolved(context.Background(), id, "alice@op", Resolution{Kind: ResolutionGrant})
			}
			if err != nil {
				t.Fatalf("decide: %v", err)
			}
			evs := sink.snapshot()
			if len(evs) != 1 {
				t.Fatalf("audit events = %d, want 1", len(evs))
			}
			ev := evs[0]
			if ev.Caller.AgentID != "alice@op" {
				t.Fatalf("approver = %q, want alice@op", ev.Caller.AgentID)
			}
			if ev.RequestedBy.AgentID != defaultCaller().AgentID {
				t.Fatalf("RequestedBy = %q, want %q", ev.RequestedBy.AgentID, defaultCaller().AgentID)
			}
			if ev.Op.Table != defaultOp().Table || ev.Op.Verb != defaultOp().Verb {
				t.Fatalf("Op = %+v, want table/verb of %+v", ev.Op, defaultOp())
			}
		})
	}
}

func TestApprovalAudit_DecideCarriesRequestOnSameReplica(t *testing.T) {
	clk := auditTestClock()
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
	ev := sink.snapshot()[0]
	if ev.RequestedBy.AgentID != defaultCaller().AgentID || ev.Op.Table != defaultOp().Table {
		t.Fatalf("Decide record lost the request: RequestedBy=%+v Op=%+v", ev.RequestedBy, ev.Op)
	}
}

func TestApprovalAudit_UnreadableRequestRefusesDecision(t *testing.T) {
	clk := auditTestClock()
	svc := readerConsole{fakeConsoleService: newFakeConsole(clk.Now), readErr: errors.New("etcd down")}
	id, _, err := NewApprovalBridge(svc, clk).RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	decider := NewApprovalBridge(svc, clk, WithApprovalAuditSink(&approvalTimeoutSink{}))
	if err := decider.Decide(context.Background(), id, "alice@op", "approved", ""); err == nil {
		t.Fatal("decision succeeded although the request it approves could not be read")
	}
	if len(svc.decided) != 0 {
		t.Fatalf("console received %d decisions, want 0", len(svc.decided))
	}
}

func TestApprovalAudit_NoRecordForAnApprovalNotPending(t *testing.T) {
	clk := auditTestClock()
	svc := readerConsole{fakeConsoleService: newFakeConsole(clk.Now)}
	id, _, err := NewApprovalBridge(svc, clk).RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	first := NewApprovalBridge(svc, clk)
	if err := first.Decide(context.Background(), id, "alice@op", "approved", ""); err != nil {
		t.Fatalf("Decide: %v", err)
	}
	sink := &approvalTimeoutSink{}
	second := NewApprovalBridge(svc, clk, WithApprovalAuditSink(sink))
	for _, target := range []string{id, "appr_does_not_exist"} {
		if err := second.Decide(context.Background(), target, "bob@op", "rejected", "no"); !errors.Is(err, ErrApprovalNotPending) {
			t.Fatalf("Decide(%s) = %v, want ErrApprovalNotPending", target, err)
		}
	}
	if n := len(sink.snapshot()); n != 0 {
		t.Fatalf("%d audit records for decisions that never happened", n)
	}
}
