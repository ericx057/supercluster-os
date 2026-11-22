package pool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func TestPoolReplicaSum_InFlightBounded(t *testing.T) {
	const ceiling, n = 8, 3
	perReplica := ceiling / n
	pools := make([]*Pool, n)
	for i := range pools {
		p, err := New(perReplica)
		if err != nil {
			t.Fatal(err)
		}
		pools[i] = p
	}
	k := Key{Tenant: "acme", Source: "s"}

	var inFlight, maxInFlight atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			for i := 0; i < 25; i++ {
				release, err := pools[(g+i)%n].Acquire(ctx, k, agent.ClassBatch, "w")
				if err != nil {
					continue
				}
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				inFlight.Add(-1)
				release()
			}
		}(g)
	}
	wg.Wait()
	if got := maxInFlight.Load(); got > int64(n*perReplica) {
		t.Fatalf("max concurrent in-flight %d exceeded summed sub-ceiling %d", got, n*perReplica)
	}
}
