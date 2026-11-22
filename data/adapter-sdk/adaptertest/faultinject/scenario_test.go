package faultinject_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestScenarioLoadFromYAML(t *testing.T) {
	t.Parallel()

	yamlPath := filepath.Join("testdata", "connect-fail.yaml")
	f, err := os.Open(yamlPath)
	if err != nil {
		t.Fatalf("open testdata/connect-fail.yaml: %v", err)
	}
	defer f.Close()

	scenario, err := faultinject.LoadScenario(f)
	if err != nil {
		t.Fatalf("LoadScenario: %v", err)
	}

	if scenario.Name != "connect-fail" {
		t.Errorf("scenario.Name = %q, want %q", scenario.Name, "connect-fail")
	}
	if len(scenario.Steps) != 2 {
		t.Fatalf("len(steps) = %d, want 2", len(scenario.Steps))
	}

	step0 := scenario.Steps[0]
	if step0.Seam != faultinject.SeamConnect {
		t.Errorf("step[0].Seam = %v, want SeamConnect", step0.Seam)
	}
	if step0.Action != faultinject.ActionError {
		t.Errorf("step[0].Action = %v, want ActionError", step0.Action)
	}
	if step0.ErrorCode != core.SOURCE_UNAVAILABLE {
		t.Errorf("step[0].ErrorCode = %v, want SOURCE_UNAVAILABLE", step0.ErrorCode)
	}
	if step0.Times != 2 {
		t.Errorf("step[0].Times = %d, want 2", step0.Times)
	}

	step1 := scenario.Steps[1]
	if step1.Seam != faultinject.SeamQueryStart {
		t.Errorf("step[1].Seam = %v, want SeamQueryStart", step1.Seam)
	}
	if step1.Action != faultinject.ActionError {
		t.Errorf("step[1].Action = %v, want ActionError", step1.Action)
	}
	if step1.ErrorCode != core.PERMISSION_DENIED {
		t.Errorf("step[1].ErrorCode = %v, want PERMISSION_DENIED", step1.ErrorCode)
	}
	if step1.Times != 1 {
		t.Errorf("step[1].Times = %d, want 1", step1.Times)
	}
}

func TestApplyScenarioRegistersInjectors(t *testing.T) {
	t.Parallel()

	yamlPath := filepath.Join("testdata", "connect-fail.yaml")
	f, err := os.Open(yamlPath)
	if err != nil {
		t.Fatalf("open testdata/connect-fail.yaml: %v", err)
	}
	defer f.Close()

	scenario, err := faultinject.LoadScenario(f)
	if err != nil {
		t.Fatalf("LoadScenario: %v", err)
	}

	h := faultinject.NewHarness()
	if err := faultinject.ApplyScenario(h, scenario); err != nil {
		t.Fatalf("ApplyScenario: %v", err)
	}

	ctx := context.Background()

	for i := 0; i < 2; i++ {
		_, fireErr := h.Fire(ctx, faultinject.SeamConnect, faultinject.SeamInfo{
			Point: faultinject.SeamConnect,
		})
		var cerr *core.Error
		if !errors.As(fireErr, &cerr) {
			t.Fatalf("connect fire %d: err = %v, want *core.Error", i, fireErr)
		}
		if cerr.Code != core.SOURCE_UNAVAILABLE {
			t.Errorf("connect fire %d: code = %v, want SOURCE_UNAVAILABLE", i, cerr.Code)
		}
	}

	action, _ := h.Fire(ctx, faultinject.SeamConnect, faultinject.SeamInfo{Point: faultinject.SeamConnect})
	if action != faultinject.ActionPass {
		t.Errorf("connect fire 3 (exhausted): action = %v, want ActionPass", action)
	}

	_, fireErr := h.Fire(ctx, faultinject.SeamQueryStart, faultinject.SeamInfo{
		Point: faultinject.SeamQueryStart,
	})
	var cerr *core.Error
	if !errors.As(fireErr, &cerr) {
		t.Fatalf("query-start fire 1: err = %v, want *core.Error", fireErr)
	}
	if cerr.Code != core.PERMISSION_DENIED {
		t.Errorf("query-start fire 1: code = %v, want PERMISSION_DENIED", cerr.Code)
	}
}

func TestApplyScenarioResetsStaleHarness(t *testing.T) {
	t.Parallel()

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryEnd, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.INTERNAL_ERROR,
		Times:  -1,
	})

	yamlPath := filepath.Join("testdata", "connect-fail.yaml")
	f, err := os.Open(yamlPath)
	if err != nil {
		t.Fatalf("open testdata/connect-fail.yaml: %v", err)
	}
	defer f.Close()

	scenario, err := faultinject.LoadScenario(f)
	if err != nil {
		t.Fatalf("LoadScenario: %v", err)
	}
	if err := faultinject.ApplyScenario(h, scenario); err != nil {
		t.Fatalf("ApplyScenario: %v", err)
	}

	ctx := context.Background()
	action, _ := h.Fire(ctx, faultinject.SeamQueryEnd, faultinject.SeamInfo{
		Point: faultinject.SeamQueryEnd,
	})
	if action != faultinject.ActionPass {
		t.Errorf("SeamQueryEnd after reset: action = %v, want ActionPass (stale must be cleared)", action)
	}
}

func TestLoadScenarioInvalidSeam(t *testing.T) {
	t.Parallel()

	yaml := `name: bad
steps:
  - seam: bogus-seam
    action: pass
    times: 1
`
	_, err := faultinject.LoadScenario(stringReader(yaml))
	if err == nil {
		t.Fatal("LoadScenario(bad seam) = nil error, want ErrInvalidSeam")
	}
	if !errors.Is(err, faultinject.ErrInvalidSeam) {
		t.Errorf("errors.Is(err, ErrInvalidSeam) = false; err = %v", err)
	}
}

func TestLoadScenarioInvalidAction(t *testing.T) {
	t.Parallel()

	yaml := `name: bad
steps:
  - seam: connect
    action: bogus-action
    times: 1
`
	_, err := faultinject.LoadScenario(stringReader(yaml))
	if err == nil {
		t.Fatal("LoadScenario(bad action) = nil error, want ErrInvalidAction")
	}
	if !errors.Is(err, faultinject.ErrInvalidAction) {
		t.Errorf("errors.Is(err, ErrInvalidAction) = false; err = %v", err)
	}
}

type stringReadCloser struct {
	data []byte
	pos  int
}

func stringReader(s string) *stringReadCloser {
	return &stringReadCloser{data: []byte(s)}
}

func (r *stringReadCloser) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}
