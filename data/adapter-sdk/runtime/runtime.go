package runtime

import (
	"context"
	"fmt"
	"sync"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
)

type RuntimeOptions struct {
	LogSink LogSink

	Budget Budget

	Clock func() int64

	StrictResponseEnvelope bool
}

type Option func(*Runtime)

func WithRandSource(fn func([]byte) error) Option {
	return func(r *Runtime) {
		r.randFill = fn
	}
}

func withHostBuilder(b hostBuilder) Option {
	return func(r *Runtime) {
		r.hostBuild = b
	}
}

type Runtime struct {
	mu        sync.RWMutex
	wrt       wazero.Runtime
	opts      RuntimeOptions
	clock     func() int64
	closed    bool
	randFill  func([]byte) error
	hostBuild hostBuilder
}

func NewRuntime(ctx context.Context, opts RuntimeOptions, extraOpts ...Option) (*Runtime, error) {
	clock := opts.Clock
	if clock == nil {
		clock = defaultClock
	}

	cfg := wazero.NewRuntimeConfig().
		WithMemoryLimitPages(opts.Budget.MemoryPages()).
		WithCloseOnContextDone(true)

	wrt := wazero.NewRuntimeWithConfig(ctx, cfg)

	r := &Runtime{
		wrt:   wrt,
		opts:  opts,
		clock: clock,
	}

	for _, opt := range extraOpts {
		opt(r)
	}

	if err := instantiateHostModule(ctx, wrt, opts.LogSink, clock, r); err != nil {
		wrt.Close(ctx)
		return nil, fmt.Errorf("runtime: NewRuntime: %w", err)
	}

	return r, nil
}

func (r *Runtime) Compile(ctx context.Context, wasm []byte) (*CompiledModule, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil, core.New(core.INIT_ERROR, "runtime is closed")
	}

	compileCtx := experimental.WithFunctionListenerFactory(ctx, globalCPUListenerFactory{})

	compiled, err := r.wrt.CompileModule(compileCtx, wasm)
	if err != nil {
		return nil, core.Wrap(core.INIT_ERROR, fmt.Errorf("compile: %w", err))
	}

	if err := validateImports(compiled); err != nil {
		compiled.Close(ctx)
		return nil, core.Wrap(core.INIT_ERROR, err)
	}

	return &CompiledModule{
		rt:       r,
		compiled: compiled,
	}, nil
}

func (r *Runtime) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil
	}
	r.closed = true
	return r.wrt.Close(ctx)
}

func validateImports(compiled wazero.CompiledModule) error {
	for _, imp := range compiled.ImportedFunctions() {
		modName, _, _ := imp.Import()
		if modName != envModuleName {
			return fmt.Errorf("banned import module %q: guest must only import from %q", modName, envModuleName)
		}
	}
	for _, imp := range compiled.ImportedMemories() {
		modName, _, _ := imp.Import()
		if modName != envModuleName {
			return fmt.Errorf("banned memory import from module %q", modName)
		}
	}
	return nil
}

func (r *Runtime) internalHostModule(name string) api.Module {
	return r.wrt.Module(name)
}

var requiredExports = []string{"alloc", "free", "invoke"}

func checkRequiredExports(mod api.Module) error {
	for _, name := range requiredExports {
		fn := mod.ExportedFunction(name)
		if fn == nil {
			return core.Wrap(
				core.INIT_ERROR,
				fmt.Errorf("guest module missing required export: %q", name),
			)
		}
	}
	return nil
}
