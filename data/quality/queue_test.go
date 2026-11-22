package quality

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestFindingsQueueEnqueuePendingAck(t *testing.T) {
	q := NewFindingsQueue(WithQueueClock(func() time.Time { return time.Unix(1700000000, 0) }))
	f := Finding{TenantID: "t1", SourceID: "pg", Object: "users", Column: "email", Family: FamilyCompleteness, Value: 0.2, Threshold: 0.05}
	if err := q.Enqueue(context.Background(), f); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if got := q.Pending("t1"); len(got) != 1 {
		t.Fatalf("pending = %d, want 1", len(got))
	}
	if got := q.Pending("other"); len(got) != 0 {
		t.Errorf("cross-tenant leak: %d", len(got))
	}
	if err := q.Ack(context.Background(), "t1", "users", "email", FamilyCompleteness, "alice"); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if got := q.Pending("t1"); len(got) != 0 {
		t.Errorf("after ack pending = %d, want 0", len(got))
	}
}

func TestFindingsQueueEnqueueMissingFields(t *testing.T) {
	q := NewFindingsQueue()
	err := q.Enqueue(context.Background(), Finding{Object: "users"})
	if err == nil {
		t.Fatal("missing tenant: Enqueue() = nil, want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
	if q.Enqueue(context.Background(), Finding{TenantID: "t1"}) == nil {
		t.Fatal("missing object: Enqueue() = nil, want error")
	}
}

func TestFindingsQueueEnqueueSetsTimestamp(t *testing.T) {
	fixed := time.Unix(1700000000, 0)
	q := NewFindingsQueue(WithQueueClock(func() time.Time { return fixed }))
	f := Finding{TenantID: "t1", Object: "o"}
	if err := q.Enqueue(context.Background(), f); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	got := q.Pending("t1")
	if len(got) != 1 || !got[0].RaisedAt.Equal(fixed) {
		t.Errorf("RaisedAt not set by clock: %v", got)
	}
}

func TestFindingsQueuePendingAllTenants(t *testing.T) {
	q := NewFindingsQueue()
	_ = q.Enqueue(context.Background(), Finding{TenantID: "t1", Object: "o1"})
	_ = q.Enqueue(context.Background(), Finding{TenantID: "t2", Object: "o2"})
	all := q.Pending("")
	if len(all) != 2 {
		t.Errorf("pending('') = %d, want 2", len(all))
	}
}

func TestFindingsQueueAckMissingOperator(t *testing.T) {
	q := NewFindingsQueue()
	err := q.Ack(context.Background(), "t1", "o", "c", FamilyCompleteness, "")
	if err == nil {
		t.Fatal("missing operator: Ack() = nil, want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestFindingsQueueAckMiss(t *testing.T) {
	q := NewFindingsQueue()
	err := q.Ack(context.Background(), "t1", "no-such-object", "c", FamilyCompleteness, "alice")
	if err == nil {
		t.Fatal("ack miss: Ack() = nil, want SCHEMA_NOT_FOUND")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Errorf("want SCHEMA_NOT_FOUND, got %v", err)
	}
}

func TestFindingsQueueSweep(t *testing.T) {
	q := NewFindingsQueue()
	n, err := q.Sweep(context.Background())
	if err != nil || n != 0 {
		t.Errorf("Sweep() = (%d, %v), want (0, nil)", n, err)
	}
}

func TestWithQueueClockNilIgnored(t *testing.T) {
	q := NewFindingsQueue(WithQueueClock(nil))
	if q == nil {
		t.Fatal("NewFindingsQueue(nil clock) returned nil")
	}
	f := Finding{TenantID: "t1", Object: "o"}
	if err := q.Enqueue(context.Background(), f); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	got := q.Pending("t1")
	if len(got) != 1 {
		t.Fatalf("pending = %d, want 1", len(got))
	}
	if got[0].RaisedAt.IsZero() {
		t.Error("RaisedAt is zero: default clock was not preserved after WithQueueClock(nil)")
	}
}
