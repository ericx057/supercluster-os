package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAdmission_AcquireUnderCapSucceeds(t *testing.T) {
	t.Parallel()
	adm := newAdmission(3)
	if err := adm.Acquire(context.Background()); err != nil {
		t.Errorf("1st acquire: %v", err)
	}
	if err := adm.Acquire(context.Background()); err != nil {
		t.Errorf("2nd acquire: %v", err)
	}
	if got := adm.Inflight(); got != 2 {
		t.Errorf("Inflight: got %d, want 2", got)
	}
}

func TestAdmission_AcquireOverCapFailsRateLimited(t *testing.T) {
	t.Parallel()
	adm := newAdmission(2)
	_ = adm.Acquire(context.Background())
	_ = adm.Acquire(context.Background())
	err := adm.Acquire(context.Background())
	if err == nil {
		t.Fatal("expected error at cap+1")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
		t.Errorf("got %v, want RATE_LIMITED", err)
	}
	if got := adm.Inflight(); got != 2 {
		t.Errorf("Inflight after rejection: got %d, want 2", got)
	}
}

func TestAdmission_ReleaseDecrements(t *testing.T) {
	t.Parallel()
	adm := newAdmission(1)
	_ = adm.Acquire(context.Background())
	if err := adm.Acquire(context.Background()); err == nil {
		t.Fatal("expected RATE_LIMITED at cap")
	}
	adm.Release()
	if err := adm.Acquire(context.Background()); err != nil {
		t.Errorf("acquire after release: %v", err)
	}
}

func TestAdmission_ZeroCapDisabled(t *testing.T) {
	t.Parallel()
	adm := newAdmission(0)
	for i := 0; i < 100; i++ {
		if err := adm.Acquire(context.Background()); err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
	}
}

func TestAdmission_ReleaseUnderflowSafe(t *testing.T) {
	t.Parallel()
	adm := newAdmission(2)
	adm.Release()
	if got := adm.Inflight(); got < 0 {
		t.Errorf("Inflight went negative: %d", got)
	}
}

func TestQueryAcquiresAdmissionAndReleases(t *testing.T) {
	t.Parallel()
	a, conn := queryAdapter(t, nil)
	gc := conn.(*grpcConnection)
	for i := 0; i < gc.cfg.MaxInFlight; i++ {
		if err := gc.admission.Acquire(context.Background()); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	_, err := a.Query(context.Background(), conn, happyQuery())
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
		t.Errorf("expected RATE_LIMITED, got %v", err)
	}
}
