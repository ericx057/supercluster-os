package runtime

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
)

func TestRuntimeLoadValid(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if mod == nil {
		t.Fatal("expected non-nil CompiledModule")
	}

	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())
}

func TestRuntimeLoadMissingExports(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	for _, tc := range []struct {
		name string
		wasm []byte
	}{
		{"missing_alloc", testdata.MissingAllocModule()},
		{"missing_invoke", testdata.MissingInvokeModule()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mod, err := rt.Compile(context.Background(), tc.wasm)
			if err == nil {
				if mod != nil {
					_, instErr := mod.NewInstance(context.Background())
					if instErr == nil {
						t.Fatal("expected INIT_ERROR from NewInstance, got nil")
					}
					err = instErr
				}
			}
			if err == nil {
				t.Fatal("expected error, got nil")
			}

			var coreErr *core.Error
			if !errors.As(err, &coreErr) {
				t.Fatalf("expected *core.Error, got %T: %v", err, err)
			}
			if coreErr.Code != core.INIT_ERROR {
				t.Errorf("error code: got %v want INIT_ERROR", coreErr.Code)
			}
			if errors.Unwrap(coreErr) == nil {
				t.Error("expected non-nil cause via Unwrap")
			}
		})
	}
}

func TestRuntimeLoadMalformedBytes(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	garbage := bytes.Repeat([]byte{0xDE, 0xAD, 0xBE, 0xEF}, 64)
	_, err := rt.Compile(context.Background(), garbage)
	if err == nil {
		t.Fatal("expected error loading malformed bytes, got nil")
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("error code: got %v want INIT_ERROR", coreErr.Code)
	}
}

func TestRuntimeConcurrentLoads(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)
	errCh := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			mod, err := rt.Compile(context.Background(), testdata.ValidModule())
			if err != nil {
				errCh <- err
				return
			}
			inst, err := mod.NewInstance(context.Background())
			if err != nil {
				errCh <- err
				return
			}
			inst.Close(context.Background())
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("concurrent load error: %v", err)
	}
}

func TestRuntimeClose(t *testing.T) {
	sink := &captureLogSink{}
	rt, err := NewRuntime(context.Background(), defaultRuntimeOptions(sink))
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	_, err = rt.Compile(context.Background(), testdata.ValidModule())
	if err == nil {
		t.Error("expected error after Close, got nil")
	}
}

func TestRuntimeLoadBannedMemoryImport(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	_, err := rt.Compile(context.Background(), testdata.BannedMemoryImportModule())
	if err == nil {
		t.Fatal("expected error for banned memory import, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("code: got %v want INIT_ERROR", coreErr.Code)
	}
}

func TestNewRuntimeWithCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	_, err := NewRuntime(ctx, opts)
	if err != nil {
		t.Logf("NewRuntime with cancelled ctx returned error (expected): %v", err)
	}
}

func TestRuntimeCompileAfterClose(t *testing.T) {
	sink := &captureLogSink{}
	rt, err := NewRuntime(context.Background(), defaultRuntimeOptions(sink))
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	rt.Close(context.Background())

	_, err = rt.Compile(context.Background(), testdata.ValidModule())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("code: got %v want INIT_ERROR", coreErr.Code)
	}
}

func TestNewInstanceAfterRuntimeClose(t *testing.T) {
	sink := &captureLogSink{}
	rt, err := NewRuntime(context.Background(), defaultRuntimeOptions(sink))
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	mod, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	rt.Close(context.Background())

	_, err = mod.NewInstance(context.Background())
	if err == nil {
		t.Error("expected error after runtime close, got nil")
	}
}
