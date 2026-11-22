package runtime

import (
	"sync/atomic"
	"time"
)

const (
	wasmPageBytes = 64 * 1024

	defaultMemoryBytes uint64 = 256 * 1024 * 1024

	defaultCPUEntries uint64 = 5e8

	defaultDeadline = 30 * time.Second
)

type Budget struct {
	// Rounded down to whole 64 KiB pages.
	MemoryBytes uint64

	// CPUEntries caps WASM function-entry events, a proxy for CPU time; exceeding
	// it yields ADAPTER_BUDGET_EXCEEDED.
	CPUEntries uint64

	// Deadline bounds the wall-clock time of one Invoke call.
	Deadline time.Duration
}

type BudgetOption func(*Budget)

func WithMemoryBytes(n uint64) BudgetOption {
	return func(b *Budget) { b.MemoryBytes = n }
}

func WithCPUEntries(n uint64) BudgetOption {
	return func(b *Budget) { b.CPUEntries = n }
}

func WithDeadline(d time.Duration) BudgetOption {
	return func(b *Budget) { b.Deadline = d }
}

func NewBudget(opts ...BudgetOption) Budget {
	b := Budget{
		MemoryBytes: defaultMemoryBytes,
		CPUEntries:  defaultCPUEntries,
		Deadline:    defaultDeadline,
	}
	for _, opt := range opts {
		opt(&b)
	}
	return b
}

func (b Budget) MemoryPages() uint32 {
	return uint32(b.MemoryBytes / wasmPageBytes)
}

type cpuCounter struct {
	entries atomic.Uint64
	limit   uint64
}

func newCPUCounter(limit uint64) *cpuCounter {
	return &cpuCounter{limit: limit}
}

func (c *cpuCounter) increment() {
	c.entries.Add(1)
}

func (c *cpuCounter) count() uint64 {
	return c.entries.Load()
}

// A zero limit means unlimited.
func (c *cpuCounter) exceeded() bool {
	if c.limit == 0 {
		return false
	}
	return c.entries.Load() >= c.limit
}

// Called per Invoke so the budget applies per call, not cumulatively.
func (c *cpuCounter) reset() {
	c.entries.Store(0)
}
