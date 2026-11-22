package dispatcher

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestDispatchFlight_CoalescesConcurrentColdDuplicates(t *testing.T) {
	var g dispatchFlight
	var execs atomic.Int64
	fn := func() (core.Result, error) {
		execs.Add(1)
		time.Sleep(5 * time.Millisecond)
		return core.Result{}, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _, _ = g.do(context.Background(), "acme|k1", fn) }()
	}
	wg.Wait()
	if n := execs.Load(); n != 1 {
		t.Fatalf("F2: 20 concurrent same-key dispatches executed %d times, want 1", n)
	}
}
