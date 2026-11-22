package dispatcher

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestStatusString(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   Status
		want string
	}{
		{StatusUnspecified, "unspecified"},
		{StatusPending, "pending"},
		{StatusCommitted, "committed"},
		{StatusActed, "acted"},
		{StatusResulted, "resulted"},
		{StatusFailed, "failed"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("Status(%d).String() = %q want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestOutboxPutInitialState(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	rec, err := ob.Put(context.Background(), IntentRecord{
		Tenant: "t1", Operation: "select", SourceID: "s1", QueryHash: "sha256:abc",
	})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if rec.IntentID == "" {
		t.Fatalf("IntentID empty")
	}
	if rec.Status != StatusPending {
		t.Fatalf("Status = %v want StatusPending", rec.Status)
	}
	if !rec.CreatedAt.Equal(rec.UpdatedAt) {
		t.Fatalf("CreatedAt(%v) != UpdatedAt(%v) on fresh row", rec.CreatedAt, rec.UpdatedAt)
	}
}

func TestOutboxIntentIDUniqueAndSequenced(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	ctx := context.Background()
	a, err := ob.Put(ctx, IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1", QueryHash: "sha256:a"})
	if err != nil {
		t.Fatalf("Put A: %v", err)
	}
	b, err := ob.Put(ctx, IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1", QueryHash: "sha256:b"})
	if err != nil {
		t.Fatalf("Put B: %v", err)
	}
	if a.IntentID == b.IntentID {
		t.Fatalf("duplicate IntentID %q", a.IntentID)
	}
	if !strings.Contains(a.IntentID, "t1") {
		t.Fatalf("IntentID %q does not include tenant", a.IntentID)
	}
}

func TestOutboxValidTransitions(t *testing.T) {
	t.Parallel()
	type step struct {
		to    Status
		valid bool
	}
	cases := []struct {
		name  string
		steps []step
	}{
		{"pending_committed", []step{{StatusCommitted, true}}},
		{"committed_acted", []step{{StatusCommitted, true}, {StatusActed, true}}},
		{"acted_resulted", []step{{StatusCommitted, true}, {StatusActed, true}, {StatusResulted, true}}},
		{"pending_failed", []step{{StatusFailed, true}}},
		{"committed_failed", []step{{StatusCommitted, true}, {StatusFailed, true}}},
		{"acted_failed", []step{{StatusCommitted, true}, {StatusActed, true}, {StatusFailed, true}}},
		{"resulted_terminal", []step{
			{StatusCommitted, true}, {StatusActed, true}, {StatusResulted, true},
			{StatusFailed, false}, {StatusActed, false}, {StatusCommitted, false},
		}},
		{"failed_terminal", []step{{StatusFailed, true}, {StatusCommitted, false}, {StatusActed, false}, {StatusResulted, false}}},
		{"pending_acted_skip", []step{{StatusActed, false}}},
		{"acted_committed_backwards", []step{{StatusCommitted, true}, {StatusActed, true}, {StatusCommitted, false}}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ob := NewInMemoryOutbox()
			rec, err := ob.Put(context.Background(), IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1"})
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			for i, step := range tc.steps {
				err := ob.Mark(context.Background(), rec.IntentID, step.to)
				if step.valid && err != nil {
					t.Fatalf("step %d (%v): want valid, got %v", i, step.to, err)
				}
				if !step.valid {
					if err == nil {
						t.Fatalf("step %d (%v): want ErrInvalidTransition, got nil", i, step.to)
					}
					if !errors.Is(err, ErrInvalidTransition) {
						t.Fatalf("step %d: err %v does not wrap ErrInvalidTransition", i, err)
					}
					var ce *core.Error
					if !errors.As(err, &ce) {
						t.Fatalf("step %d: err %T must be *core.Error", i, err)
					}
					if ce.Code != core.INTERNAL_ERROR {
						t.Fatalf("step %d: code = %v want INTERNAL_ERROR", i, ce.Code)
					}
				}
			}
		})
	}
}

func TestOutboxMarkUnknownID(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	err := ob.Mark(context.Background(), "nope", StatusCommitted)
	if err == nil {
		t.Fatalf("Mark unknown: want error")
	}
	if !errors.Is(err, ErrIntentNotFound) {
		t.Fatalf("err %v does not wrap ErrIntentNotFound", err)
	}
}

func TestOutboxUpdatedAtAdvancesOnMark(t *testing.T) {
	t.Parallel()
	clk := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	ob := NewInMemoryOutbox().WithClock(clk.Now)
	rec, err := ob.Put(context.Background(), IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1"})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	created := rec.UpdatedAt
	clk.advance(time.Second)
	if err := ob.Mark(context.Background(), rec.IntentID, StatusCommitted); err != nil {
		t.Fatalf("Mark: %v", err)
	}
	got, err := ob.Get(context.Background(), rec.IntentID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !got.UpdatedAt.After(created) {
		t.Fatalf("UpdatedAt(%v) not after CreatedAt(%v)", got.UpdatedAt, created)
	}
}

func TestOutboxIncrementAttempts(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	rec, err := ob.Put(context.Background(), IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1"})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	for i := 1; i <= 3; i++ {
		got, err := ob.IncrementAttempts(context.Background(), rec.IntentID)
		if err != nil {
			t.Fatalf("IncrementAttempts: %v", err)
		}
		if got != i {
			t.Fatalf("attempt %d: got %d want %d", i, got, i)
		}
	}
}

func TestOutboxIncrementAttemptsUnknownID(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	_, err := ob.IncrementAttempts(context.Background(), "nope")
	if err == nil {
		t.Fatalf("want error")
	}
	if !errors.Is(err, ErrIntentNotFound) {
		t.Fatalf("err %v does not wrap ErrIntentNotFound", err)
	}
}

func TestOutboxGetReturnsSnapshot(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	rec, err := ob.Put(context.Background(), IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1", QueryHash: "sha256:abc"})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := ob.Get(context.Background(), rec.IntentID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got.Status = StatusResulted
	got.Tenant = "mutated"
	again, err := ob.Get(context.Background(), rec.IntentID)
	if err != nil {
		t.Fatalf("Get-2: %v", err)
	}
	if again.Status == StatusResulted {
		t.Fatalf("stored Status mutated through returned snapshot")
	}
	if again.Tenant == "mutated" {
		t.Fatalf("stored Tenant mutated through returned snapshot")
	}
}

func TestOutboxConcurrent(t *testing.T) {
	t.Parallel()
	ob := NewInMemoryOutbox()
	ctx := context.Background()
	const N = 64
	ids := make([]string, N)
	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			rec, err := ob.Put(ctx, IntentRecord{Tenant: "t1", Operation: "select", SourceID: "s1"})
			if err == nil {
				ids[i] = rec.IntentID
			}
		}()
	}
	wg.Wait()
	wg.Add(N)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			if ids[i] == "" {
				return
			}
			_ = ob.Mark(ctx, ids[i], StatusCommitted)
		}()
	}
	wg.Wait()
}
