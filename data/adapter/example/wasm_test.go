package example

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
)

type noopSink struct{}

func (noopSink) Log(_ uint32, _ string) {}

func TestReferenceModuleIsWellFormed(t *testing.T) {
	t.Parallel()

	mod := ReferenceModule()
	if len(mod) == 0 {
		t.Fatal("ReferenceModule() returned empty bytes")
	}

	magic := []byte{0x00, 0x61, 0x73, 0x6d}
	if !bytes.HasPrefix(mod, magic) {
		t.Fatalf("ReferenceModule() does not start with WASM magic bytes; got %x", mod[:4])
	}

	ctx := context.Background()
	rt, err := runtime.NewRuntime(ctx, runtime.RuntimeOptions{
		LogSink: noopSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(10 * time.Second)),
	})
	if err != nil {
		t.Fatalf("runtime.NewRuntime: %v", err)
	}
	defer rt.Close(ctx)

	compiled, err := rt.Compile(ctx, mod)
	if err != nil {
		t.Fatalf("runtime.Compile rejected ReferenceModule: %v", err)
	}
	if compiled == nil {
		t.Fatal("Compile returned nil CompiledModule")
	}
}

func TestReferenceModuleIsDeterministic(t *testing.T) {
	t.Parallel()

	m1 := ReferenceModule()
	m2 := ReferenceModule()
	if !bytes.Equal(m1, m2) {
		t.Errorf("ReferenceModule() is not deterministic: len %d vs %d", len(m1), len(m2))
	}
}
