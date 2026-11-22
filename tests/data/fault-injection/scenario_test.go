package faultinjection

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const canonicalYAML = `name: cancel-mid-query
description: panic at query-start to drive dispatcher quarantine
steps:
  - seam: query-start
    action: panic
    message: synthetic_panic
    times: 1
  - seam: query-end
    action: pass
    times: 1
`

var expectedCanonicalScenario = Scenario{
	Name:        "cancel-mid-query",
	Description: "panic at query-start to drive dispatcher quarantine",
	Steps: []Step{
		{
			Seam:    SeamQueryStart,
			Action:  ActionPanic,
			Message: "synthetic_panic",
			Times:   1,
		},
		{
			Seam:   SeamQueryEnd,
			Action: ActionPass,
			Times:  1,
		},
	},
}

func TestScenario_LoadCanonical_FromBuffer(t *testing.T) {
	t.Parallel()
	got, err := LoadScenario(bytes.NewBufferString(canonicalYAML))
	if err != nil {
		t.Fatalf("LoadScenario err = %v, want nil", err)
	}
	assertScenarioEqual(t, got, expectedCanonicalScenario)
}

func TestScenario_LoadCanonical_FromDisk(t *testing.T) {
	t.Parallel()
	fixturePath := filepath.Join("scenarios", "cancel-mid-query.yaml")
	f, err := os.Open(fixturePath)
	if err != nil {
		t.Fatalf("open(%s) err = %v", fixturePath, err)
	}
	defer f.Close()
	got, err := LoadScenario(f)
	if err != nil {
		t.Fatalf("LoadScenario(disk) err = %v, want nil", err)
	}
	assertScenarioEqual(t, got, expectedCanonicalScenario)
}

func TestScenario_LoadEmpty_Errors(t *testing.T) {
	t.Parallel()
	if _, err := LoadScenario(bytes.NewBuffer(nil)); err == nil {
		t.Fatal("LoadScenario(empty) err = nil, want non-nil")
	}
}

func TestScenario_LoadMalformed_Errors(t *testing.T) {
	t.Parallel()
	bad := "this is not yaml: :\n  : not"
	if _, err := LoadScenario(strings.NewReader(bad)); err == nil {
		t.Fatal("LoadScenario(malformed) err = nil, want non-nil")
	}
}

func TestScenario_LoadUnknownSeam_WrapsSentinel(t *testing.T) {
	t.Parallel()
	bad := `name: x
steps:
  - seam: not-a-real-seam
    action: pass
    times: 1
`
	_, err := LoadScenario(strings.NewReader(bad))
	if err == nil {
		t.Fatal("LoadScenario(unknown seam) err = nil, want wrapped ErrInvalidSeam")
	}
	if !errors.Is(err, ErrInvalidSeam) {
		t.Fatalf("LoadScenario(unknown seam) err = %v, want errors.Is(..., ErrInvalidSeam)", err)
	}
}

func TestScenario_LoadUnknownAction_WrapsSentinel(t *testing.T) {
	t.Parallel()
	bad := `name: x
steps:
  - seam: query-start
    action: not-a-real-action
    times: 1
`
	_, err := LoadScenario(strings.NewReader(bad))
	if err == nil {
		t.Fatal("LoadScenario(unknown action) err = nil, want wrapped ErrInvalidAction")
	}
	if !errors.Is(err, ErrInvalidAction) {
		t.Fatalf("LoadScenario(unknown action) err = %v, want errors.Is(..., ErrInvalidAction)", err)
	}
}

func TestScenario_LoadNegativeDelay_Errors(t *testing.T) {
	t.Parallel()
	bad := `name: x
steps:
  - seam: query-start
    action: delay
    delay_ms: -1
    times: 1
`
	if _, err := LoadScenario(strings.NewReader(bad)); err == nil {
		t.Fatal("LoadScenario(negative delay) err = nil, want non-nil")
	}
}

func TestScenario_LoadZeroTimes_Errors(t *testing.T) {
	t.Parallel()
	bad := `name: x
steps:
  - seam: query-start
    action: pass
    times: 0
`
	if _, err := LoadScenario(strings.NewReader(bad)); err == nil {
		t.Fatal("LoadScenario(times=0) err = nil, want non-nil")
	}
}

func TestApplyScenario_DriveFires(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	s := Scenario{
		Steps: []Step{
			{Seam: SeamConnect, Action: ActionError, ErrorCode: core.SOURCE_UNAVAILABLE, Message: "s1", Times: 1},
			{Seam: SeamQueryStart, Action: ActionError, ErrorCode: core.PERMISSION_DENIED, Message: "s2", Times: 1},
			{Seam: SeamQueryEnd, Action: ActionError, ErrorCode: core.INTERNAL_ERROR, Message: "s3", Times: 1},
		},
	}
	if err := ApplyScenario(h, s); err != nil {
		t.Fatalf("ApplyScenario err = %v, want nil", err)
	}

	ctx := context.Background()
	for i, expect := range []struct {
		seam SeamPoint
		code core.ErrorCode
		msg  string
	}{
		{SeamConnect, core.SOURCE_UNAVAILABLE, "s1"},
		{SeamQueryStart, core.PERMISSION_DENIED, "s2"},
		{SeamQueryEnd, core.INTERNAL_ERROR, "s3"},
	} {
		act, err := h.Fire(ctx, expect.seam, SeamInfo{Point: expect.seam})
		if act != ActionError {
			t.Fatalf("step %d: fire action = %v, want ActionError", i, act)
		}
		var cerr *core.Error
		if !errors.As(err, &cerr) {
			t.Fatalf("step %d: fire err = %v, want *core.Error", i, err)
		}
		if cerr.Code != expect.code || cerr.Message != expect.msg {
			t.Fatalf("step %d: err = %v, want code=%v message=%q", i, cerr, expect.code, expect.msg)
		}
	}
}

func TestApplyScenario_ResetBeforeApply(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamConnect, Injector{Action: ActionError, Code: core.INTERNAL_ERROR, Message: "stale", Times: 1})

	s := Scenario{
		Steps: []Step{
			{Seam: SeamQueryStart, Action: ActionPass, Times: 1},
		},
	}
	if err := ApplyScenario(h, s); err != nil {
		t.Fatalf("ApplyScenario err = %v", err)
	}

	act, err := h.Fire(context.Background(), SeamConnect, SeamInfo{Point: SeamConnect})
	if act != ActionPass || err != nil {
		t.Fatalf("post-Apply SeamConnect fire = (%v, %v), want (ActionPass, nil) — stale injector survived Reset", act, err)
	}
}

func TestScenario_DeterministicReplay(t *testing.T) {
	t.Parallel()
	s := Scenario{
		Steps: []Step{
			{Seam: SeamQueryStart, Action: ActionError, ErrorCode: core.SOURCE_UNAVAILABLE, Message: "first", Times: 2},
			{Seam: SeamQueryStart, Action: ActionError, ErrorCode: core.INTERNAL_ERROR, Message: "second", Times: 1},
			{Seam: SeamQueryEnd, Action: ActionError, ErrorCode: core.RESULT_TOO_LARGE, Message: "end", Times: 1},
		},
	}

	h1 := NewHarness()
	h2 := NewHarness()
	if err := ApplyScenario(h1, s); err != nil {
		t.Fatalf("ApplyScenario h1 err = %v", err)
	}
	if err := ApplyScenario(h2, s); err != nil {
		t.Fatalf("ApplyScenario h2 err = %v", err)
	}

	seq := []SeamPoint{
		SeamQueryStart, SeamQueryStart, SeamQueryStart, SeamQueryEnd,
	}
	ctx := context.Background()
	for i, seam := range seq {
		a1, e1 := h1.Fire(ctx, seam, SeamInfo{Point: seam})
		a2, e2 := h2.Fire(ctx, seam, SeamInfo{Point: seam})
		if a1 != a2 {
			t.Fatalf("fire %d action divergence: h1=%v h2=%v", i, a1, a2)
		}
		m1 := errMessage(e1)
		m2 := errMessage(e2)
		if m1 != m2 {
			t.Fatalf("fire %d error message divergence: h1=%q h2=%q", i, m1, m2)
		}
	}
}

func TestScenario_AllSixSeams(t *testing.T) {
	t.Parallel()
	s := Scenario{
		Steps: []Step{
			{Seam: SeamConnect, Action: ActionPass, Times: 1},
			{Seam: SeamQueryStart, Action: ActionPass, Times: 1},
			{Seam: SeamQueryMid, Action: ActionPass, Times: 1},
			{Seam: SeamQueryEnd, Action: ActionPass, Times: 1},
			{Seam: SeamCancellation, Action: ActionPass, Times: 1},
			{Seam: SeamClose, Action: ActionPass, Times: 1},
		},
	}
	h := NewHarness()
	if err := ApplyScenario(h, s); err != nil {
		t.Fatalf("ApplyScenario err = %v", err)
	}
	for _, st := range s.Steps {
		act, err := h.Fire(context.Background(), st.Seam, SeamInfo{Point: st.Seam})
		if act != ActionPass || err != nil {
			t.Fatalf("Fire(%v) = (%v, %v), want (ActionPass, nil)", st.Seam, act, err)
		}
	}
}

func TestScenario_UnboundedTimes_Loops(t *testing.T) {
	t.Parallel()
	s := Scenario{
		Steps: []Step{
			{Seam: SeamQueryStart, Action: ActionError, ErrorCode: core.SOURCE_UNAVAILABLE, Message: "always", Times: -1},
		},
	}
	h := NewHarness()
	if err := ApplyScenario(h, s); err != nil {
		t.Fatalf("ApplyScenario err = %v", err)
	}
	for i := 0; i < 1000; i++ {
		act, _ := h.Fire(context.Background(), SeamQueryStart, SeamInfo{Point: SeamQueryStart})
		if act != ActionError {
			t.Fatalf("iter %d: act = %v, want ActionError (unbounded)", i, act)
		}
	}
}

func TestScenario_DelayMsConversion(t *testing.T) {
	t.Parallel()
	s := Scenario{
		Steps: []Step{
			{Seam: SeamQueryStart, Action: ActionDelay, DelayMs: 25, Times: 1},
		},
	}
	h := NewHarness()
	if err := ApplyScenario(h, s); err != nil {
		t.Fatalf("ApplyScenario err = %v", err)
	}
	start := time.Now()
	_, _ = h.Fire(context.Background(), SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("Fire elapsed = %v, want >= 20ms (DelayMs=25 -> ~25ms)", elapsed)
	}
}

func assertScenarioEqual(t *testing.T, got, want Scenario) {
	t.Helper()
	if got.Name != want.Name {
		t.Errorf("Name = %q, want %q", got.Name, want.Name)
	}
	if got.Description != want.Description {
		t.Errorf("Description = %q, want %q", got.Description, want.Description)
	}
	if len(got.Steps) != len(want.Steps) {
		t.Fatalf("len(Steps) = %d, want %d (got=%+v)", len(got.Steps), len(want.Steps), got.Steps)
	}
	for i := range want.Steps {
		if got.Steps[i] != want.Steps[i] {
			t.Errorf("Steps[%d] = %+v, want %+v", i, got.Steps[i], want.Steps[i])
		}
	}
}

func errMessage(err error) string {
	if err == nil {
		return ""
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce.Message
	}
	return err.Error()
}
