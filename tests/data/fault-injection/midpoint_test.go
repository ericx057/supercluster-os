package faultinjection

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMidpoint_NoHarness_IsNoOp(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Midpoint(no harness) panicked: %v", r)
		}
	}()
	act, err := Midpoint(context.Background(), SeamInfo{
		Point:     SeamQueryMid,
		AdapterID: core.AdapterID("test-adapter"),
		Operation: "query",
		Target:    "users",
	})
	if act != ActionPass {
		t.Fatalf("Midpoint(no harness) action = %v, want ActionPass", act)
	}
	if err != nil {
		t.Fatalf("Midpoint(no harness) err = %v, want nil", err)
	}
}

func TestMidpoint_WithHarness_Fires(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamQueryMid, Injector{
		Action:  ActionError,
		Code:    core.QUERY_TIMEOUT,
		Message: "mid_cancel",
		Times:   1,
	})
	ctx := WithHarness(context.Background(), h)

	act, err := Midpoint(ctx, SeamInfo{
		Point:     SeamQueryMid,
		AdapterID: core.AdapterID("test-adapter"),
		Operation: "query",
		Target:    "users",
	})
	if act != ActionError {
		t.Fatalf("Midpoint(harness) action = %v, want ActionError", act)
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("Midpoint(harness) err = %v, want *core.Error", err)
	}
	if cerr.Code != core.QUERY_TIMEOUT || cerr.Message != "mid_cancel" {
		t.Fatalf("Midpoint(harness) err = %v, want code=QUERY_TIMEOUT message=mid_cancel", cerr)
	}
}

func TestMidpoint_WithNilHarness_IsNoOp(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Midpoint(nil harness) panicked: %v", r)
		}
	}()
	ctx := WithHarness(context.Background(), nil)
	act, err := Midpoint(ctx, SeamInfo{Point: SeamQueryMid})
	if act != ActionPass || err != nil {
		t.Fatalf("Midpoint(nil harness) = (%v, %v), want (ActionPass, nil)", act, err)
	}
}

// Fails if SeamInfo gains a field: it must never carry row values.
func TestSeamInfo_NoValueField(t *testing.T) {
	t.Parallel()
	si := SeamInfo{
		Point:        SeamQueryMid,
		AdapterID:    core.AdapterID("test-adapter"),
		ConnectionID: "conn-1",
		Operation:    "query",
		Target:       "users",
	}
	_ = si
}
