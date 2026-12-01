package faultinjection

import (
	"context"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const unboundedTimes = -1

// remaining: unboundedTimes, or >0 for the live budget; 0 is removed at Fire.
type queueEntry struct {
	inj       Injector
	remaining int
}

// The zero value is not valid; use NewHarness. A plain Mutex because every Fire
// writes.
type Harness struct {
	mu     sync.Mutex
	queues map[SeamPoint][]queueEntry
}

func NewHarness() *Harness {
	return &Harness{
		queues: make(map[SeamPoint][]queueEntry),
	}
}

// Register appends to seam p's FIFO queue. Times must be positive or -1
// (unbounded); 0 panics.
func (h *Harness) Register(p SeamPoint, inj Injector) {
	if inj.Times == 0 || inj.Times < unboundedTimes {
		panic("faultinjection: Injector.Times must be >= 1 or -1 (unbounded)")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.queues[p] = append(h.queues[p], queueEntry{inj: inj, remaining: inj.Times})
}

func (h *Harness) Clear(p SeamPoint) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.queues, p)
}

func (h *Harness) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.queues = make(map[SeamPoint][]queueEntry)
}

// Fire returns the head injector's Action, plus its *core.Error for ActionError.
// The Harness never panics or cancels: for ActionPanic and ActionCancel the
// caller acts. ActionDelay sleeps outside the lock and stops early if ctx ends.
func (h *Harness) Fire(ctx context.Context, p SeamPoint, info SeamInfo) (Action, error) {
	h.mu.Lock()
	queue := h.queues[p]
	if len(queue) == 0 {
		h.mu.Unlock()
		return ActionPass, nil
	}
	// Copy before mutating so the unlocked dispatch sees a stable Injector.
	entry := queue[0]
	inj := entry.inj
	if entry.remaining != unboundedTimes {
		entry.remaining--
		if entry.remaining <= 0 {
			h.queues[p] = append([]queueEntry(nil), queue[1:]...)
		} else {
			queue[0] = entry
			h.queues[p] = queue
		}
	}
	h.mu.Unlock()

	return dispatch(ctx, inj)
}

func dispatch(ctx context.Context, inj Injector) (Action, error) {
	switch inj.Action {
	case ActionPass:
		return ActionPass, nil
	case ActionError:
		code := inj.Code
		if code == core.OK {
			// Code OK would make an error injector indistinguishable from Pass.
			code = core.INTERNAL_ERROR
		}
		return ActionError, core.New(code, inj.Message)
	case ActionPanic:
		return ActionPanic, nil
	case ActionDelay:
		if inj.Delay > 0 {
			timer := time.NewTimer(inj.Delay)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
			case <-timer.C:
			}
		}
		return ActionDelay, nil
	case ActionCancel:
		return ActionCancel, nil
	default:
		// Unknown actions pass rather than block the call.
		return ActionPass, nil
	}
}
