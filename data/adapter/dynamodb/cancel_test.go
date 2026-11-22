package dynamodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestCancel_ArmReturnsDerivedCtx_WithTimerSet(t *testing.T) {
	t.Parallel()
	w := newDynamoCancel(50 * time.Millisecond)
	armed, release := w.Arm(context.Background())
	defer release()
	deadline, ok := armed.Deadline()
	if !ok {
		t.Fatal("Arm did not set a deadline on the derived ctx")
	}
	if d := time.Until(deadline); d <= 0 || d > 60*time.Millisecond {
		t.Errorf("deadline distance = %v, want roughly 50ms", d)
	}
}

func TestCancel_TimerFires_ContextDone_ErrIsTimeout(t *testing.T) {
	t.Parallel()
	w := newDynamoCancel(20 * time.Millisecond)
	armed, release := w.Arm(context.Background())
	defer release()
	select {
	case <-armed.Done():
		if !errors.Is(armed.Err(), context.DeadlineExceeded) {
			t.Errorf("Err = %v, want context.DeadlineExceeded", armed.Err())
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timer did not fire within the budget")
	}
}

func TestCancel_ReleaseCancelsBeforeTimer(t *testing.T) {
	t.Parallel()
	w := newDynamoCancel(2 * time.Second)
	armed, release := w.Arm(context.Background())
	release()
	select {
	case <-armed.Done():
	case <-time.After(200 * time.Millisecond):
		t.Fatal("release did not cancel the derived ctx")
	}
}

func TestCancel_ZeroTimeout_NoArmedDeadline(t *testing.T) {
	t.Parallel()
	w := newDynamoCancel(0)
	armed, release := w.Arm(context.Background())
	defer release()
	if _, ok := armed.Deadline(); ok {
		t.Error("zero timeout must NOT set a deadline")
	}
}

func TestCancel_Integration_CtxErr_MapsToQueryTimeout(t *testing.T) {
	t.Parallel()
	w := newDynamoCancel(20 * time.Millisecond)
	armed, release := w.Arm(context.Background())
	defer release()
	<-armed.Done()

	m := NewErrMap()
	wrapped := m.Wrap(armed.Err())
	var ce *core.Error
	if !errors.As(wrapped, &ce) {
		t.Fatalf("wrapped error is not *core.Error: %v", wrapped)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("Code = %v, want QUERY_TIMEOUT", ce.Code)
	}
}
