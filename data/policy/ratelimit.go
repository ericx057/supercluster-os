package policy

import (
	"fmt"
	"math"
	"sync"
	"time"
)

const secondsPerMinute = 60.0

type Clock interface {
	Now() time.Time
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// FakeClock is exported for cross-package tests.
type FakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start}
}

func (f *FakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

type RateLimiter interface {
	// When granted is false, retryAfter > 0.
	Reserve(tenant, role string, op Operation, resolved ResolvedAllow) (granted bool, retryAfter time.Duration)

	Reset()
}

type LimiterOption func(*limiterImpl)

func WithRateLimiterClock(c Clock) LimiterOption {
	return func(l *limiterImpl) { l.clock = c }
}

func NewRateLimiter(opts ...LimiterOption) RateLimiter {
	l := &limiterImpl{clock: wallClock{}}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

type limiterImpl struct {
	buckets sync.Map // key string -> *bucketSet
	clock   Clock
}

// Each bucket has its own mutex so read, write and bytes reservations on one key do not contend.
type bucketSet struct {
	reads  bucket
	writes bucket
	bytes  bucket
}

// capacity == 0 means unconfigured, i.e. unbounded.
type bucket struct {
	mu          sync.Mutex
	tokens      float64
	capacity    float64
	refillRate  float64 // tokens per second
	lastRefill  time.Time
	initialised bool
}

// configure restocks on first touch or a capacity change; false means unconfigured.
func (b *bucket) configure(capacity float64, now time.Time) bool {
	if capacity <= 0 {
		return false
	}
	if !b.initialised || b.capacity != capacity {
		b.capacity = capacity
		b.refillRate = capacity / secondsPerMinute
		b.tokens = capacity
		b.lastRefill = now
		b.initialised = true
	}
	return true
}

func (b *bucket) refill(now time.Time) {
	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed <= 0 {
		return
	}
	b.tokens += b.refillRate * elapsed
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
	b.lastRefill = now
}

// Caller holds b.mu.
func (b *bucket) peekAvailable(required float64, now time.Time) (bool, time.Duration) {
	b.refill(now)
	if b.tokens >= required {
		return true, 0
	}
	deficit := required - b.tokens
	waitSecs := deficit / b.refillRate
	waitNanos := waitSecs * float64(time.Second)
	var wait time.Duration
	if waitNanos >= float64(math.MaxInt64) {
		wait = time.Duration(math.MaxInt64)
	} else {
		wait = time.Duration(waitNanos)
	}
	if wait <= 0 {
		wait = time.Nanosecond
	}
	return false, wait
}

// Caller holds b.mu and confirmed availability in the same critical section.
func (b *bucket) deduct(required float64) {
	b.tokens -= required
}

// Read and Write consult their count bucket plus the shared bytes bucket; other verbs pass.
func (l *limiterImpl) Reserve(tenant, role string, op Operation, resolved ResolvedAllow) (bool, time.Duration) {
	limits := resolved.RateLimits
	if limits == nil {
		return true, 0
	}
	set := l.loadOrStoreSet(fmt.Sprintf("%d:%s|%d:%s", len(tenant), tenant, len(role), role))
	now := l.clock.Now()

	switch op.Verb {
	case VerbRead, VerbAggregate:
		return l.checkPair(&set.reads, float64(limits.ReadsPerMin),
			&set.bytes, float64(limits.BytesPerMin), float64(op.EstBytes), now)
	case VerbWrite:
		return l.checkPair(&set.writes, float64(limits.WritesPerMin),
			&set.bytes, float64(limits.BytesPerMin), float64(op.EstBytes), now)
	default:
		return true, 0
	}
}

// checkPair locks count then bytes (global order) and mutates only once both pass,
// so a denial draws no tokens.
func (l *limiterImpl) checkPair(count *bucket, countCap float64, bytes *bucket, bytesCap, estBytes float64, now time.Time) (bool, time.Duration) {
	countActive := count.lockAndConfigure(countCap, now)
	if countActive {
		defer count.mu.Unlock()
	}
	bytesActive := bytes.lockAndConfigure(bytesCap, now)
	if bytesActive {
		defer bytes.mu.Unlock()
	}

	var (
		countOK    = true
		countRetry time.Duration
		bytesOK    = true
		bytesRetry time.Duration
	)
	if countActive {
		countOK, countRetry = count.peekAvailable(1, now)
	}
	if bytesActive {
		if estBytes <= 0 {
			bytesOK, bytesRetry = true, 0
		} else {
			bytesOK, bytesRetry = bytes.peekAvailable(estBytes, now)
		}
	}

	if !countOK || !bytesOK {
		retry := countRetry
		if bytesRetry > retry {
			retry = bytesRetry
		}
		return false, retry
	}

	if countActive {
		count.deduct(1)
	}
	if bytesActive && estBytes > 0 {
		bytes.deduct(estBytes)
	}
	return true, 0
}

// Returns false without holding the lock when the bucket is unconfigured.
func (b *bucket) lockAndConfigure(capacity float64, now time.Time) bool {
	b.mu.Lock()
	if !b.configure(capacity, now) {
		b.mu.Unlock()
		return false
	}
	return true
}

func (l *limiterImpl) loadOrStoreSet(key string) *bucketSet {
	if v, ok := l.buckets.Load(key); ok {
		return v.(*bucketSet)
	}
	fresh := &bucketSet{}
	actual, _ := l.buckets.LoadOrStore(key, fresh)
	return actual.(*bucketSet)
}

func (l *limiterImpl) Reset() {
	l.buckets.Range(func(k, _ any) bool {
		l.buckets.Delete(k)
		return true
	})
}
