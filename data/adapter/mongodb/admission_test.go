package mongodb

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMongoAdmission_AcquireUnderCapacity_ReturnsNil(t *testing.T) {
	t.Parallel()
	a := newMongoAdmission(3)
	for i := 0; i < 3; i++ {
		if err := a.Acquire(context.Background()); err != nil {
			t.Fatalf("Acquire %d: %v", i, err)
		}
	}
}

func TestMongoAdmission_AcquireAtCapacity_ReturnsRateLimited(t *testing.T) {
	t.Parallel()
	a := newMongoAdmission(1)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	err := a.Acquire(context.Background())
	if err == nil {
		t.Fatal("second acquire must surface RATE_LIMITED")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
		t.Errorf("want RATE_LIMITED, got %v", err)
	}
}

func TestMongoAdmission_Release_AllowsSubsequentAcquire(t *testing.T) {
	t.Parallel()
	a := newMongoAdmission(1)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	a.Release()
	if err := a.Acquire(context.Background()); err != nil {
		t.Errorf("acquire after release should succeed: %v", err)
	}
}

func TestMongoAdmission_ZeroCapacityFallsBackToSpecDefault(t *testing.T) {
	t.Parallel()
	a := newMongoAdmission(0)
	if a.Capacity() != 1000 {
		t.Errorf("default capacity = %d, want 1000", a.Capacity())
	}
}

func TestMongoAdmission_AcquireRespectsCtxCancel(t *testing.T) {
	t.Parallel()
	a := newMongoAdmission(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := a.Acquire(ctx)
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("want QUERY_TIMEOUT on cancelled ctx, got %v", err)
	}
}
