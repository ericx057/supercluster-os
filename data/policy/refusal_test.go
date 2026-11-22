package policy

import (
	"context"
	"errors"
	"testing"
)

func testRefusalCaller() Caller {
	return Caller{AgentID: "agent-stranger", TenantID: "acme"}
}

func testRefusalOp() Operation {
	return Operation{Verb: VerbRead, Source: "crm", Table: "contacts"}
}

func TestRecordRefusal_EmitsOneDenyEvent(t *testing.T) {
	sink := &captureSink{}
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg), WithServiceDecisionSink(sink))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	if err := svc.RecordRefusal(context.Background(), testRefusalCaller(), testRefusalOp(), ReasonMissingRole); err != nil {
		t.Fatalf("RecordRefusal: %v", err)
	}

	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Outcome != OutcomeDeny {
		t.Fatalf("outcome = %v, want OutcomeDeny", ev.Outcome)
	}
	if ev.Reason != ReasonMissingRole {
		t.Fatalf("reason = %q, want %q", ev.Reason, ReasonMissingRole)
	}
	if ev.Caller.AgentID != "agent-stranger" || ev.Caller.TenantID != "acme" {
		t.Fatalf("caller = %+v, want the partial caller passed in", ev.Caller)
	}
}

func TestRecordRefusal_NilSinkIsANoOp(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.RecordRefusal(context.Background(), testRefusalCaller(), testRefusalOp(), ReasonMissingRole); err != nil {
		t.Fatalf("RecordRefusal with no sink wired: %v", err)
	}
}

func TestRecordRefusal_NilServiceIsANoOp(t *testing.T) {
	var svc *Service
	if err := svc.RecordRefusal(context.Background(), testRefusalCaller(), testRefusalOp(), ReasonMissingRole); err != nil {
		t.Fatalf("RecordRefusal on a nil Service: %v", err)
	}
}

func TestRecordRefusal_ReturnsSinkErrorRatherThanSwallowingIt(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	sinkErr := errors.New("chain unavailable")
	svc, err := NewService(WithServiceKeyRegistry(reg), WithServiceDecisionSink(&errorSink{err: sinkErr}))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.RecordRefusal(context.Background(), testRefusalCaller(), testRefusalOp(), ReasonMissingRole); err == nil {
		t.Fatal("RecordRefusal swallowed the sink error")
	}
}
