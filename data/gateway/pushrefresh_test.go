package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type counter struct {
	mu   sync.Mutex
	n    int
	fail bool
}

func (c *counter) run(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	if c.fail {
		return errors.New("refresh failed")
	}
	return nil
}

func (c *counter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *counter) setFail(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fail = v
}

func waitFor(t *testing.T, d time.Duration, why string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", why)
}

func TestPushRefreshSignalBeatsTheFloor(t *testing.T) {
	c := &counter{}
	sig := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go PushRefresh(ctx, c.run, sig, PushRefreshOptions{
		Floor:       time.Hour,
		MinInterval: 2 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
	})

	sig <- struct{}{}
	waitFor(t, 2*time.Second, "a signalled refresh", func() bool { return c.count() >= 1 })
}

func TestPushRefreshFloorStillFiresWithoutSignals(t *testing.T) {
	c := &counter{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go PushRefresh(ctx, c.run, nil, PushRefreshOptions{
		Floor:       6 * time.Millisecond,
		MinInterval: 2 * time.Millisecond,
	})

	waitFor(t, 2*time.Second, "the floor to refresh twice", func() bool { return c.count() >= 2 })
}

func TestPushRefreshSurvivesAClosedSignalChannel(t *testing.T) {
	c := &counter{}
	sig := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go PushRefresh(ctx, c.run, sig, PushRefreshOptions{
		Floor:       4 * time.Millisecond,
		MinInterval: 2 * time.Millisecond,
	})
	close(sig)

	waitFor(t, 2*time.Second, "the floor to keep refreshing after close", func() bool { return c.count() >= 3 })
}

func TestPushRefreshCoalescesABurst(t *testing.T) {
	c := &counter{}
	sig := make(chan struct{}, 1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go PushRefresh(ctx, c.run, sig, PushRefreshOptions{
		Floor:       time.Hour,
		MinInterval: 40 * time.Millisecond,
	})
	for i := 0; i < 500; i++ {
		sig <- struct{}{}
	}

	waitFor(t, 2*time.Second, "the burst to be served", func() bool { return c.count() >= 1 })
	time.Sleep(100 * time.Millisecond)
	if got := c.count(); got > 5 {
		t.Fatalf("500 coalesced signals produced %d refreshes; the burst was not coalesced", got)
	}
}

func TestPushRefreshBacksOffOnFailureAndRecovers(t *testing.T) {
	c := &counter{}
	c.setFail(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go PushRefresh(ctx, c.run, nil, PushRefreshOptions{
		Floor:       2 * time.Millisecond,
		MinInterval: 2 * time.Millisecond,
		MaxBackoff:  200 * time.Millisecond,
	})

	waitFor(t, 2*time.Second, "the first failed attempt", func() bool { return c.count() >= 1 })
	time.Sleep(300 * time.Millisecond)
	failing := c.count()
	if failing > 20 {
		t.Fatalf("a failing refresh ran %d times in 300ms; it is not backing off", failing)
	}

	c.setFail(false)
	waitFor(t, 3*time.Second, "refreshes to resume after recovery", func() bool { return c.count() > failing+1 })
}

func TestPushRefreshOptionDefaults(t *testing.T) {
	o := PushRefreshOptions{}.withDefaults()
	if o.MinInterval <= 0 || o.Floor < o.MinInterval || o.MaxBackoff < o.MinInterval {
		t.Fatalf("incoherent defaults: %+v", o)
	}
	o = PushRefreshOptions{Floor: time.Millisecond, MinInterval: time.Second}.withDefaults()
	if o.Floor != time.Second {
		t.Fatalf("a floor below MinInterval must be raised to it, got %v", o.Floor)
	}
}

func TestPushRefreshNilRefreshReturns(t *testing.T) {
	done := make(chan struct{})
	go func() {
		PushRefresh(context.Background(), nil, nil, PushRefreshOptions{})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("PushRefresh with a nil refresh func did not return")
	}
}

func TestPushRefreshKeepsAPendingSignalAcrossAFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &counter{fail: true}
	sig := make(chan struct{}, 1)
	go PushRefresh(ctx, c.run, sig, PushRefreshOptions{
		Floor: time.Hour, MinInterval: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond,
	})

	sig <- struct{}{}
	waitFor(t, 2*time.Second, "the first (failing) refresh", func() bool { return c.count() >= 1 })
	c.setFail(false)
	waitFor(t, 2*time.Second, "the retained signal to drive a retry", func() bool { return c.count() >= 2 })
}
