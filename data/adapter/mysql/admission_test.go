package mysql

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMySQL_Admission_AllowsUpToCapacity(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(3)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := a.Acquire(ctx); err != nil {
			t.Fatalf("Acquire #%d: unexpected error %v", i+1, err)
		}
	}
}

func TestMySQL_Admission_RateLimitedWhenSaturated(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(1)
	ctx := context.Background()
	if err := a.Acquire(ctx); err != nil {
		t.Fatalf("first Acquire: unexpected error %v", err)
	}
	err := a.Acquire(ctx)
	if err == nil {
		t.Fatal("second Acquire: want RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("second Acquire: want *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("second Acquire: code = %v, want RATE_LIMITED", ce.Code)
	}
}

func TestMySQL_Admission_ReleaseRestoresCapacity(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(1)
	ctx := context.Background()
	if err := a.Acquire(ctx); err != nil {
		t.Fatalf("Acquire #1: %v", err)
	}
	a.Release()
	if err := a.Acquire(ctx); err != nil {
		t.Fatalf("Acquire #2 after Release: %v", err)
	}
}

func TestMySQL_Admission_DefaultCapacityIs1000WhenZero(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(0)
	if got := a.Capacity(); got != 1000 {
		t.Errorf("Capacity = %d, want 1000 (default for non-positive maxInFlight)", got)
	}
}

func TestMySQL_Admission_DefaultCapacityIs1000WhenNegative(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(-5)
	if got := a.Capacity(); got != 1000 {
		t.Errorf("Capacity = %d, want 1000 (default for negative maxInFlight)", got)
	}
}

func TestMySQL_Admission_HonoursContextCancellation(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(10)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := a.Acquire(ctx)
	if err == nil {
		t.Fatal("Acquire on cancelled ctx: want QUERY_TIMEOUT, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Acquire: want *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("Acquire: code = %v, want QUERY_TIMEOUT", ce.Code)
	}
}

func TestMySQL_Admission_InFlightReportsCorrectCount(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(10)
	ctx := context.Background()
	if got := a.InFlight(); got != 0 {
		t.Errorf("InFlight pre-Acquire = %d, want 0", got)
	}
	for i := 0; i < 2; i++ {
		if err := a.Acquire(ctx); err != nil {
			t.Fatalf("Acquire #%d: %v", i+1, err)
		}
	}
	if got := a.InFlight(); got != 2 {
		t.Errorf("InFlight after 2 Acquires = %d, want 2", got)
	}
	a.Release()
	if got := a.InFlight(); got != 1 {
		t.Errorf("InFlight after Release = %d, want 1", got)
	}
}

func TestMySQL_Admission_ReleaseOnEmptyDoesNotPanic(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Release on empty admission panicked: %v", r)
		}
	}()
	a := newMyAdmission(5)
	a.Release()
}

func TestMySQL_Admission_RateLimitedErrorIncludesRetryAfter(t *testing.T) {
	t.Parallel()
	a := newMyAdmission(1)
	ctx := context.Background()
	if err := a.Acquire(ctx); err != nil {
		t.Fatalf("first Acquire: %v", err)
	}
	err := a.Acquire(ctx)
	if err == nil {
		t.Fatal("second Acquire: want RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("second Acquire: want *core.Error, got %T", err)
	}
	wantKeys := map[string]bool{"retry_after": false, "reason": false}
	for _, k := range ce.FieldKeys {
		if _, ok := wantKeys[k]; ok {
			wantKeys[k] = true
		}
	}
	for k, seen := range wantKeys {
		if !seen {
			t.Errorf("FieldKeys missing %q: got %v", k, ce.FieldKeys)
		}
	}
}
