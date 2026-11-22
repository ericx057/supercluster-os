package cleanse

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeInvoker struct {
	ok bool
}

func (f fakeInvoker) Invoke(_ context.Context, req abi.Request) (*abi.Response, error) {
	if !f.ok {
		return &abi.Response{CallID: req.CallID, OK: false}, nil
	}
	var in string
	_ = json.Unmarshal(req.Payload, &in)
	out, _ := json.Marshal(in + "!")
	return &abi.Response{CallID: req.CallID, OK: true, Result: out}, nil
}

type badResultInvoker struct{}

func (b badResultInvoker) Invoke(_ context.Context, req abi.Request) (*abi.Response, error) {
	return &abi.Response{CallID: req.CallID, OK: true, Result: []byte("INVALID_JSON{{")}, nil
}

type errorInvoker struct{}

func (e errorInvoker) Invoke(_ context.Context, _ abi.Request) (*abi.Response, error) {
	return nil, errors.New("invoke failed")
}

type nilRespInvoker struct{}

func (n nilRespInvoker) Invoke(_ context.Context, req abi.Request) (*abi.Response, error) {
	return nil, nil
}

func TestWASMTransformSlotsIntoSeam(t *testing.T) {
	var _ Transform = (*wasmTransform)(nil)

	w := newWASMTransform(fakeInvoker{ok: true})
	out, act, err := w.Apply(Row{"c": "hi"}, "c")
	if err != nil {
		t.Fatal(err)
	}
	if out != "hi!" || act != ActionChanged {
		t.Errorf("wasm apply = %q/%v, want hi!/changed", out, act)
	}

	wq := newWASMTransform(fakeInvoker{ok: false})
	if out, act, _ := wq.Apply(Row{"c": "hi"}, "c"); act != ActionQuarantine || out != "hi" {
		t.Errorf("not-ok response = %q/%v, want quarantine/preserved", out, act)
	}
}

func TestWASMTransformDecodeError(t *testing.T) {
	wb := newWASMTransform(badResultInvoker{})
	out, act, err := wb.Apply(Row{"c": "hi"}, "c")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("decode error: want CLEANSE_RULE_INVALID, got %v", err)
	}
	if out != "hi" || act != ActionUnchanged {
		t.Errorf("decode error: want hi/unchanged, got %q/%v", out, act)
	}
}

func TestWASMTransformInvokeError(t *testing.T) {
	we := newWASMTransform(errorInvoker{})
	out, act, err := we.Apply(Row{"c": "hi"}, "c")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("invoke error: want CLEANSE_RULE_INVALID, got %v", err)
	}
	if out != "hi" || act != ActionUnchanged {
		t.Errorf("invoke error: want hi/unchanged, got %q/%v", out, act)
	}
}

func TestWASMTransformNilResponse(t *testing.T) {
	wn := newWASMTransform(nilRespInvoker{})
	out, act, err := wn.Apply(Row{"c": "hi"}, "c")
	if err != nil {
		t.Fatalf("nil response: unexpected error %v", err)
	}
	if act != ActionQuarantine || out != "hi" {
		t.Errorf("nil response: want quarantine/hi, got %v/%q", act, out)
	}
}
