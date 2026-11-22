package cleanse

import (
	"context"
	"encoding/json"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type invoker interface {
	Invoke(ctx context.Context, req abi.Request) (*abi.Response, error)
}

var _ invoker = (*runtime.Instance)(nil)

const wasmTransformMethod = abi.MethodPing

// Reserved for a future custom-transform rule type; compile never returns it.
type wasmTransform struct {
	inst invoker
}

var _ Transform = (*wasmTransform)(nil)

func newWASMTransform(inst invoker) *wasmTransform { return &wasmTransform{inst: inst} }

func (w *wasmTransform) Apply(row Row, column string) (string, Action, error) {
	in := row[column]
	payload, err := json.Marshal(in)
	if err != nil {
		return in, ActionUnchanged, core.New(core.CLEANSE_RULE_INVALID, "cleanse: wasm payload encode failed")
	}
	resp, err := w.inst.Invoke(context.Background(), abi.Request{
		Method:  wasmTransformMethod,
		CallID:  "cleanse-preview",
		Payload: payload,
	})
	if err != nil {
		return in, ActionUnchanged, core.New(core.CLEANSE_RULE_INVALID, "cleanse: wasm transform failed")
	}
	if resp == nil || !resp.OK {
		return in, ActionQuarantine, nil
	}
	var out string
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		return in, ActionUnchanged, core.New(core.CLEANSE_RULE_INVALID, "cleanse: wasm result decode failed")
	}
	return out, changedAction(in, out), nil
}
