package wasm

import (
	"context"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type instancePool struct {
	rt        *runtime.Runtime
	code      *runtime.CompiledModule
	instances chan *runtime.Instance
	size      int
	mu        sync.Mutex
	closed    bool

	// Cancelled by Close so a replacement stuck in NewInstance does not leak.
	lifeCtx    context.Context
	lifeCancel context.CancelFunc
}

func newInstancePool(ctx context.Context, rt *runtime.Runtime, code *runtime.CompiledModule, size int) (*instancePool, error) {
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	p := &instancePool{
		rt:         rt,
		code:       code,
		instances:  make(chan *runtime.Instance, size),
		size:       size,
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
	}

	for i := 0; i < size; i++ {
		inst, err := code.NewInstance(ctx)
		if err != nil {
			lifeCancel()
			close(p.instances)
			for existing := range p.instances {
				_ = existing.Close(ctx)
			}
			return nil, err
		}
		p.instances <- inst
	}

	return p, nil
}

// Returns SOURCE_UNAVAILABLE once closed and CONTEXT_CANCELED if ctx ends first.
func (p *instancePool) Get(ctx context.Context) (*runtime.Instance, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, core.New(core.SOURCE_UNAVAILABLE, "instance pool is closed")
	}
	p.mu.Unlock()

	select {
	case inst := <-p.instances:
		return inst, nil
	case <-p.lifeCtx.Done():
		// Close ran after the check above and drained the channel.
		return nil, core.New(core.SOURCE_UNAVAILABLE, "instance pool is closed")
	case <-ctx.Done():
		return nil, core.Wrap(core.CONTEXT_CANCELED, ctx.Err())
	}
}

func (p *instancePool) Put(inst *runtime.Instance, healthy bool) {
	if healthy {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = inst.Close(context.Background())
			return
		}
		select {
		case p.instances <- inst:
			p.mu.Unlock()
			return
		default:
			p.mu.Unlock()
			_ = inst.Close(context.Background())
			return
		}
	}

	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	_ = inst.Close(context.Background())
	if closed {
		return
	}

	go func() {
		ctx := p.lifeCtx

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()

		fresh, err := p.code.NewInstance(ctx)
		if err != nil {
			return
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = fresh.Close(context.Background())
			return
		}
		select {
		case p.instances <- fresh:
			p.mu.Unlock()
		default:
			p.mu.Unlock()
			_ = fresh.Close(context.Background())
		}
	}()
}

func (p *instancePool) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	if p.lifeCancel != nil {
		p.lifeCancel()
	}
	p.mu.Unlock()

	done := false
	for !done {
		select {
		case inst := <-p.instances:
			_ = inst.Close(ctx)
		default:
			done = true
		}
	}
	return nil
}
