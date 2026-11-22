package policy

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newBudget100Reads() ResolvedAllow {
	return ResolvedAllow{
		RateLimits: &RateLimits{ReadsPerMin: 100},
	}
}

func newBudget100Writes() ResolvedAllow {
	return ResolvedAllow{
		RateLimits: &RateLimits{WritesPerMin: 100},
	}
}

func newBudgetReadsAndBytes() ResolvedAllow {
	return ResolvedAllow{
		RateLimits: &RateLimits{
			ReadsPerMin: 100,
			BytesPerMin: 1 << 20,
		},
	}
}

func newBudgetBytesOnly(bytesPerMin int64) ResolvedAllow {
	return ResolvedAllow{
		RateLimits: &RateLimits{BytesPerMin: bytesPerMin},
	}
}

func readOp(bytes int64) Operation {
	return Operation{Verb: VerbRead, Table: "t", EstBytes: bytes}
}

func writeOp(bytes int64) Operation {
	return Operation{Verb: VerbWrite, Table: "t", EstBytes: bytes}
}

func TestRate_AllowUnderLimit(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	for i := 0; i < 5; i++ {
		granted, ra := rl.Reserve("tenant-a", "role-a", readOp(0), resolved)
		if !granted {
			t.Fatalf("op %d: expected granted, got DENY with retryAfter=%v", i, ra)
		}
		if ra != 0 {
			t.Fatalf("op %d: granted but retryAfter=%v, expected 0", i, ra)
		}
	}
}

func TestRate_DenyOverLimit_ReturnsRetryAfter(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	for i := 0; i < 100; i++ {
		granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved)
		if !granted {
			t.Fatalf("op %d: expected granted while filling bucket", i)
		}
	}
	granted, ra := rl.Reserve("tenant-a", "role-a", readOp(0), resolved)
	if granted {
		t.Fatalf("expected DENY at 101st op, got grant")
	}
	if ra <= 0 {
		t.Fatalf("expected retryAfter > 0, got %v", ra)
	}
	if ra >= time.Minute {
		t.Fatalf("expected retryAfter < 1 minute, got %v", ra)
	}
}

func TestRate_TokenBucket_RefillsOverTime(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); !granted {
			t.Fatalf("op %d: expected granted while filling bucket", i)
		}
	}
	if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); granted {
		t.Fatalf("expected DENY before refill")
	}
	clk.Advance(2 * time.Minute)
	granted, ra := rl.Reserve("tenant-a", "role-a", readOp(0), resolved)
	if !granted {
		t.Fatalf("expected grant after refill, got DENY retryAfter=%v", ra)
	}
}

func TestRate_PerTenant_Isolated(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-a", "role-x", readOp(0), resolved); !granted {
			t.Fatalf("tenant-a op %d denied unexpectedly", i)
		}
	}
	if granted, _ := rl.Reserve("tenant-a", "role-x", readOp(0), resolved); granted {
		t.Fatalf("expected tenant-a to be over-quota")
	}
	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-b", "role-x", readOp(0), resolved); !granted {
			t.Fatalf("tenant-b op %d denied; quiet tenant must not be starved", i)
		}
	}
}

func TestRate_PerRole_Isolated(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); !granted {
			t.Fatalf("role-a op %d denied unexpectedly", i)
		}
	}
	if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); granted {
		t.Fatalf("expected role-a to be over-quota")
	}
	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-a", "role-b", readOp(0), resolved); !granted {
			t.Fatalf("role-b op %d denied; sibling role must be unaffected", i)
		}
	}
}

func TestRate_Composite_MostRestrictive_BytesAndReads(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudgetReadsAndBytes()

	op := readOp(2 << 20)
	granted, ra := rl.Reserve("tenant-a", "role-a", op, resolved)
	if granted {
		t.Fatalf("expected DENY: bytes budget (1 MB) less than estimated (2 MB)")
	}
	if ra <= 0 {
		t.Fatalf("expected retryAfter > 0, got %v", ra)
	}
}

func TestRate_Fairness_NoisyTenantDoesNotStarveQuiet(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(4)
	for i := 0; i < 4; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = rl.Reserve("noisy", "role-x", readOp(0), resolved)
				}
			}
		}()
	}

	quietGranted := 0
	for i := 0; i < 10; i++ {
		granted, _ := rl.Reserve("quiet", "role-x", readOp(0), resolved)
		if granted {
			quietGranted++
		}
	}

	close(stop)
	wg.Wait()

	if quietGranted < 8 {
		t.Fatalf("quiet tenant only got %d/10 grants under contention; per-tenant buckets failed", quietGranted)
	}
}

func TestRate_Concurrent_NoRace(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	const goroutines = 200
	var granted int64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			ok, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved)
			if ok {
				atomic.AddInt64(&granted, 1)
			}
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt64(&granted); got != 100 {
		t.Fatalf("expected exactly 100 grants out of 200, got %d", got)
	}
}

func TestRate_Reset_OnNewBundle(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Reads()

	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); !granted {
			t.Fatalf("op %d denied while filling bucket", i)
		}
	}
	if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); granted {
		t.Fatalf("expected DENY before reset")
	}

	rl.Reset()

	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("tenant-a", "role-a", readOp(0), resolved); !granted {
			t.Fatalf("op %d denied after reset; expected full budget", i)
		}
	}
}

func TestRate_BytesPerMin_Enforced(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudgetBytesOnly(1024)

	op := readOp(4096)
	granted, ra := rl.Reserve("tenant-a", "role-a", op, resolved)
	if granted {
		t.Fatalf("expected DENY (4 KB > 1 KB/min cap)")
	}
	if ra <= 0 {
		t.Fatalf("expected retryAfter > 0, got %v", ra)
	}
}

func TestRateAux_NilRateLimits_PassThrough(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	for _, v := range []Verb{VerbRead, VerbWrite, VerbDelete} {
		granted, ra := rl.Reserve("t", "r", Operation{Verb: v}, ResolvedAllow{})
		if !granted || ra != 0 {
			t.Fatalf("verb %s: expected pass-through, got granted=%v ra=%v", v, granted, ra)
		}
	}
}

func TestRateAux_OtherVerbs_PassThrough(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := ResolvedAllow{RateLimits: &RateLimits{ReadsPerMin: 1, WritesPerMin: 1, BytesPerMin: 1}}
	for _, v := range []Verb{VerbDelete, VerbIntrospect, VerbSubscribe, VerbSagaStep} {
		granted, _ := rl.Reserve("t", "r", Operation{Verb: v, EstBytes: 1 << 30}, resolved)
		if !granted {
			t.Fatalf("verb %s: expected pass-through", v)
		}
	}
}

func TestRateAux_WriteBucket_Enforced(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := newBudget100Writes()
	for i := 0; i < 100; i++ {
		if granted, _ := rl.Reserve("t", "r", writeOp(0), resolved); !granted {
			t.Fatalf("write %d denied unexpectedly", i)
		}
	}
	if granted, ra := rl.Reserve("t", "r", writeOp(0), resolved); granted || ra <= 0 {
		t.Fatalf("expected DENY at 101st write, got granted=%v ra=%v", granted, ra)
	}
}

func TestRateAux_CountDenied_BytesNotConsumed(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	resolved := ResolvedAllow{RateLimits: &RateLimits{ReadsPerMin: 1, BytesPerMin: 1024}}

	if granted, _ := rl.Reserve("t", "r", readOp(100), resolved); !granted {
		t.Fatalf("first read should grant")
	}
	if granted, _ := rl.Reserve("t", "r", readOp(100), resolved); granted {
		t.Fatalf("second read should DENY (reads exhausted)")
	}
	clk.Advance(70 * time.Second)
	if granted, ra := rl.Reserve("t", "r", readOp(900), resolved); !granted {
		t.Fatalf("third read denied; bytes bucket likely double-decremented (ra=%v)", ra)
	}
}

func TestRateAux_ProductionWallClock(t *testing.T) {
	rl := NewRateLimiter()
	resolved := newBudget100Reads()
	if granted, _ := rl.Reserve("t", "r", readOp(0), resolved); !granted {
		t.Fatalf("wall-clock limiter should grant under empty budget")
	}
}
