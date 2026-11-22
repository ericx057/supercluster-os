package federation

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFlight_CoalescesConcurrentCallers(t *testing.T) {
	var g flightGroup
	var calls atomic.Int32
	leaderIn := make(chan struct{})
	release := make(chan struct{})
	const n = 10
	var arrived, finished sync.WaitGroup
	arrived.Add(n)
	finished.Add(n)
	results := make([]flightResult, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer finished.Done()
			arrived.Done()
			fr, _, err := g.do(context.Background(), "k", func() (flightResult, error) {
				if calls.Add(1) == 1 {
					close(leaderIn)
				}
				<-release
				return flightResult{sha: "s"}, nil
			})
			if err != nil {
				t.Error(err)
			}
			results[i] = fr
		}(i)
	}
	<-leaderIn
	arrived.Wait()
	time.Sleep(50 * time.Millisecond)
	close(release)
	finished.Wait()
	if got := calls.Load(); got < 1 || got >= n {
		t.Fatalf("single-flight suppressed nothing: fn ran %d of %d times", got, n)
	}
	for _, r := range results {
		if r.sha != "s" {
			t.Fatal("every caller must receive a shared-shaped result")
		}
	}
}

func TestFlight_LeaderErrorPropagatesAndClears(t *testing.T) {
	var g flightGroup
	boom := errors.New("boom")
	if _, _, err := g.do(context.Background(), "k", func() (flightResult, error) { return flightResult{}, boom }); !errors.Is(err, boom) {
		t.Fatalf("want boom, got %v", err)
	}
	var ran bool
	if _, _, err := g.do(context.Background(), "k", func() (flightResult, error) { ran = true; return flightResult{}, nil }); err != nil || !ran {
		t.Fatalf("key not cleared after error: ran=%v err=%v", ran, err)
	}
}

func TestFlight_LeaderPanicClearsAndRepanics(t *testing.T) {
	var g flightGroup
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("panic must propagate to the leader's caller")
			}
		}()
		_, _, _ = g.do(context.Background(), "k", func() (flightResult, error) {
			panic("boom")
		})
	}()
	var ran bool
	if _, _, err := g.do(context.Background(), "k", func() (flightResult, error) { ran = true; return flightResult{sha: "ok"}, nil }); err != nil || !ran {
		t.Fatalf("key not cleared after panic: ran=%v err=%v", ran, err)
	}
}

func TestFlight_FollowerHonorsItsOwnContext(t *testing.T) {
	var g flightGroup
	gate := make(chan struct{})
	started := make(chan struct{})
	go g.do(context.Background(), "k", func() (flightResult, error) { close(started); <-gate; return flightResult{}, nil })
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := g.do(ctx, "k", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("follower must return its ctx error, got %v", err)
	}
	close(gate)
}
