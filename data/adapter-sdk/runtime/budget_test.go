package runtime

import (
	"context"
	"testing"
	"time"
)

func TestBudgetDefaults(t *testing.T) {
	b := NewBudget()
	if b.Deadline != 30*time.Second {
		t.Errorf("default Deadline: got %v want %v", b.Deadline, 30*time.Second)
	}
	want := uint64(256 * 1024 * 1024)
	if b.MemoryBytes != want {
		t.Errorf("default MemoryBytes: got %d want %d", b.MemoryBytes, want)
	}
	if b.CPUEntries != 5e8 {
		t.Errorf("default CPUEntries: got %d want %d", b.CPUEntries, uint64(5e8))
	}
}

func TestBudgetOptions(t *testing.T) {
	b := NewBudget(
		WithMemoryBytes(64<<20),
		WithCPUEntries(1e6),
		WithDeadline(5*time.Second),
	)
	if b.MemoryBytes != 64<<20 {
		t.Errorf("MemoryBytes: got %d want %d", b.MemoryBytes, uint64(64<<20))
	}
	if b.CPUEntries != 1e6 {
		t.Errorf("CPUEntries: got %d want %d", b.CPUEntries, uint64(1e6))
	}
	if b.Deadline != 5*time.Second {
		t.Errorf("Deadline: got %v want %v", b.Deadline, 5*time.Second)
	}
}

func TestBudgetMemoryPagesFloor(t *testing.T) {
	b := Budget{MemoryBytes: 65 << 10}
	if got := b.MemoryPages(); got != 1 {
		t.Errorf("MemoryPages(65<<10): got %d want 1", got)
	}
}

func TestBudgetMemoryPagesAtBoundary(t *testing.T) {
	b1 := Budget{MemoryBytes: 64 << 10}
	if got := b1.MemoryPages(); got != 1 {
		t.Errorf("MemoryPages(64<<10): got %d want 1", got)
	}
	b2 := Budget{MemoryBytes: 128 << 10}
	if got := b2.MemoryPages(); got != 2 {
		t.Errorf("MemoryPages(128<<10): got %d want 2", got)
	}
}

func TestBudgetMemoryPagesZero(t *testing.T) {
	b := Budget{MemoryBytes: 0}
	if got := b.MemoryPages(); got != 0 {
		t.Errorf("MemoryPages(0): got %d want 0", got)
	}
}

func TestBudgetCPUListenerCount(t *testing.T) {
	counter := newCPUCounter(1000)
	for i := 0; i < 500; i++ {
		counter.increment()
	}
	if counter.count() != 500 {
		t.Errorf("count: got %d want 500", counter.count())
	}
	for i := 500; i < 1000; i++ {
		counter.increment()
	}
	if !counter.exceeded() {
		t.Error("expected exceeded=true at cap")
	}
}

func TestCPUListenerDirectCalls(t *testing.T) {
	counter := newCPUCounter(5)
	inst := &Instance{counter: counter}

	factory := globalCPUListenerFactory{}

	listener := factory.NewFunctionListener(nil)
	if listener == nil {
		t.Fatal("expected non-nil listener")
	}

	instCtx := context.WithValue(context.Background(), invokeContextKey{}, inst)

	listener.After(context.Background(), nil, nil, nil)
	listener.Abort(context.Background(), nil, nil, nil)

	listener.Before(context.Background(), nil, nil, nil, nil)
	if counter.count() != 0 {
		t.Errorf("Before without instance should be no-op, got count %d", counter.count())
	}

	for i := 0; i < 4; i++ {
		listener.Before(instCtx, nil, nil, nil, nil)
	}
	if counter.count() != 4 {
		t.Errorf("count: got %d want 4", counter.count())
	}
	if counter.exceeded() {
		t.Error("should not be exceeded at 4 out of 5")
	}

	listener.Before(instCtx, nil, nil, nil, nil)
	if !counter.exceeded() {
		t.Error("expected exceeded at cap 5")
	}
}

func TestCPUListenerFiresCancel(t *testing.T) {
	counter := newCPUCounter(1)
	inst := &Instance{counter: counter}

	cancelled := false
	cancel := context.CancelFunc(func() { cancelled = true })
	inst.invokeCancel.Store(&cancel)

	factory := globalCPUListenerFactory{}
	listener := factory.NewFunctionListener(nil)

	instCtx := context.WithValue(context.Background(), invokeContextKey{}, inst)

	listener.Before(instCtx, nil, nil, nil, nil)

	if !cancelled {
		t.Error("expected cancel to be called when CPU cap reached")
	}
}
