package rest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAdmission_AllowsUpToMax(t *testing.T) {
	a := newAdmission(3)
	for i := 0; i < 3; i++ {
		if err := a.Acquire(context.Background()); err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
	}
	if a.Inflight() != 3 {
		t.Fatalf("inflight=%d", a.Inflight())
	}
}

func TestAdmission_RejectsBeyondMax(t *testing.T) {
	a := newAdmission(2)
	a.Acquire(context.Background())
	a.Acquire(context.Background())
	err := a.Acquire(context.Background())
	if err == nil {
		t.Fatal("expected RATE_LIMITED")
	}
	if err.Code != core.RATE_LIMITED {
		t.Fatalf("code=%s", err.Code)
	}
}

func TestAdmission_ReleaseFreesSlot(t *testing.T) {
	a := newAdmission(1)
	a.Acquire(context.Background())
	a.Release()
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAdmission_ZeroLimit_Disabled(t *testing.T) {
	a := newAdmission(0)
	for i := 0; i < 100; i++ {
		if err := a.Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAdmission_Concurrent_RaceFree(t *testing.T) {
	a := newAdmission(50)
	var ok atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := a.Acquire(context.Background()); err == nil {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 50 {
		t.Fatalf("ok=%d", ok.Load())
	}
}

func TestPoisonClassifier(t *testing.T) {
	p := newPoisonClassifier()
	cases := []struct {
		err  error
		want bool
	}{
		{nil, false},
		{context.Canceled, false},
		{context.DeadlineExceeded, false},
		{errors.New("tls handshake failure"), true},
		{errors.New("x509: certificate invalid"), true},
		{errors.New("connection refused"), true},
		{errors.New("connection reset by peer"), true},
		{errors.New("broken pipe"), true},
		{errors.New("plain old bug"), false},
	}
	for _, tc := range cases {
		if got := p.IsPoisonous(tc.err); got != tc.want {
			t.Errorf("%v → %v want %v", tc.err, got, tc.want)
		}
	}
}

func TestPoisonClassifier_MapError(t *testing.T) {
	p := newPoisonClassifier()
	if p.MapError(nil) != nil {
		t.Fatal("nil err → nil")
	}
	if p.MapError(context.Canceled).Code != core.QUERY_TIMEOUT {
		t.Fatal("cancel → timeout")
	}
	if p.MapError(errors.New("conn refused")).Code != core.SOURCE_UNAVAILABLE {
		t.Fatal("conn err → unavailable")
	}
}

func TestCancel_StatementTimeout_AppliesWhenNoDeadline(t *testing.T) {
	ctx, cancel := withStatementTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok || time.Until(dl) > 100*time.Millisecond {
		t.Fatalf("deadline=%v", dl)
	}
}

func TestCancel_StatementTimeout_HonoursCallerDeadline(t *testing.T) {
	parent, cancelParent := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelParent()
	ctx, cancel := withStatementTimeout(parent, time.Second)
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok || time.Until(dl) > 50*time.Millisecond {
		t.Fatalf("caller deadline lost: %v", dl)
	}
}

func TestCancel_StatementTimeout_ZeroBudget_Passthrough(t *testing.T) {
	ctx, cancel := withStatementTimeout(context.Background(), 0)
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Fatal("zero budget must not impose deadline")
	}
}
