package faultinject_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestHarnessForwardsToPrivate(t *testing.T) {
	t.Parallel()

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamConnect, faultinject.Injector{
		Action:  faultinject.ActionError,
		Code:    core.SOURCE_UNAVAILABLE,
		Message: "test_forward",
		Times:   1,
	})

	action, err := h.Fire(context.Background(), faultinject.SeamConnect, faultinject.SeamInfo{
		Point:     faultinject.SeamConnect,
		AdapterID: "test-adapter",
	})

	if action != faultinject.ActionError {
		t.Errorf("action = %v, want ActionError", action)
	}
	if err == nil {
		t.Fatal("err = nil, want *core.Error")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err = %T %v, want *core.Error", err, err)
	}
	if cerr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("cerr.Code = %v, want SOURCE_UNAVAILABLE", cerr.Code)
	}
	if cerr.Message != "test_forward" {
		t.Errorf("cerr.Message = %q, want %q", cerr.Message, "test_forward")
	}
}

func TestHarnessClearResets(t *testing.T) {
	t.Parallel()

	const N = 5
	h := faultinject.NewHarness()
	for i := 0; i < N; i++ {
		h.Register(faultinject.SeamQueryStart, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.INTERNAL_ERROR,
			Times:  1,
		})
	}

	h.Clear(faultinject.SeamQueryStart)

	for i := 0; i < N+1; i++ {
		action, err := h.Fire(context.Background(), faultinject.SeamQueryStart, faultinject.SeamInfo{
			Point: faultinject.SeamQueryStart,
		})
		if action != faultinject.ActionPass {
			t.Errorf("fire %d: action = %v, want ActionPass after Clear", i, action)
		}
		if err != nil {
			t.Errorf("fire %d: err = %v, want nil after Clear", i, err)
		}
	}
}

func TestHarnessResetClearsAllSeams(t *testing.T) {
	t.Parallel()

	h := faultinject.NewHarness()
	seams := []faultinject.SeamPoint{
		faultinject.SeamConnect,
		faultinject.SeamQueryStart,
		faultinject.SeamQueryMid,
		faultinject.SeamQueryEnd,
		faultinject.SeamCancellation,
		faultinject.SeamClose,
	}
	for _, s := range seams {
		h.Register(s, faultinject.Injector{
			Action: faultinject.ActionError,
			Code:   core.INTERNAL_ERROR,
			Times:  -1,
		})
	}

	h.Reset()

	for _, s := range seams {
		action, err := h.Fire(context.Background(), s, faultinject.SeamInfo{Point: s})
		if action != faultinject.ActionPass {
			t.Errorf("seam %v after Reset: action = %v, want ActionPass", s, action)
		}
		if err != nil {
			t.Errorf("seam %v after Reset: err = %v, want nil", s, err)
		}
	}
}

func TestHarnessFIFOExhaustion(t *testing.T) {
	t.Parallel()

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action:  faultinject.ActionError,
		Code:    core.PERMISSION_DENIED,
		Message: "first",
		Times:   2,
	})
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action:  faultinject.ActionError,
		Code:    core.INTERNAL_ERROR,
		Message: "second",
		Times:   1,
	})

	ctx := context.Background()
	info := faultinject.SeamInfo{Point: faultinject.SeamQueryStart}

	for i := 0; i < 2; i++ {
		_, err := h.Fire(ctx, faultinject.SeamQueryStart, info)
		var cerr *core.Error
		if !errors.As(err, &cerr) {
			t.Fatalf("fire %d: err = %v, want *core.Error", i, err)
		}
		if cerr.Code != core.PERMISSION_DENIED {
			t.Errorf("fire %d: code = %v, want PERMISSION_DENIED", i, cerr.Code)
		}
	}

	_, err := h.Fire(ctx, faultinject.SeamQueryStart, info)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("fire 3: err = %v, want *core.Error", err)
	}
	if cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("fire 3: code = %v, want INTERNAL_ERROR", cerr.Code)
	}

	action, err := h.Fire(ctx, faultinject.SeamQueryStart, info)
	if action != faultinject.ActionPass {
		t.Errorf("fire 4: action = %v, want ActionPass (all exhausted)", action)
	}
	if err != nil {
		t.Errorf("fire 4: err = %v, want nil", err)
	}
}
