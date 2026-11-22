package base

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newRetryReq(t *testing.T, method, body string) *http.Request {
	t.Helper()
	var b io.Reader
	if body != "" {
		b = bytes.NewReader([]byte(body))
	}
	r, err := http.NewRequest(method, "https://api.example.test/v1/x", b)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func respFn(status int) func() (*http.Response, error) {
	return func() (*http.Response, error) {
		return &http.Response{
			StatusCode: status,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     http.Header{},
		}, nil
	}
}

func TestRetry_RetryableStatus_5xx_Retries(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 3, BaseDelay: time.Microsecond, MaxDelay: time.Microsecond})
	attempts := 0
	doFn := func(_ *http.Request) (*http.Response, error) {
		attempts++
		if attempts < 3 {
			return respFn(503)()
		}
		return respFn(200)()
	}
	resp, err := rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn)
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	if attempts != 3 {
		t.Fatalf("attempts=%d", attempts)
	}
}

func TestRetry_RetryableStatus_429_Retries_HonoringRetryAfter(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 2, BaseDelay: time.Microsecond, MaxDelay: time.Microsecond})
	calls := 0
	doFn := func(_ *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			r, _ := respFn(429)()
			r.Header = http.Header{"Retry-After": []string{"0"}}
			return r, nil
		}
		return respFn(200)()
	}
	resp, err := rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}

func TestRetry_NonRetryableStatus_4xx_DoesNotRetry(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 3, BaseDelay: time.Microsecond})
	calls := 0
	doFn := func(_ *http.Request) (*http.Response, error) { calls++; return respFn(400)() }
	resp, err := rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 400 {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	if calls != 1 {
		t.Fatalf("4xx must not retry; got calls=%d", calls)
	}
}

func TestRetry_GETIsIdempotent_Retries(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 2, BaseDelay: time.Microsecond})
	calls := atomic.Int32{}
	doFn := func(_ *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("conn reset")
		}
		return respFn(200)()
	}
	_, err := rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn)
	if err != nil {
		t.Fatal(err)
	}
}

func TestRetry_POSTNotIdempotent_DoesNotRetryByDefault(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 3, BaseDelay: time.Microsecond})
	calls := atomic.Int32{}
	doFn := func(_ *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("conn reset")
	}
	_, err := rp.Do(context.Background(), newRetryReq(t, "POST", "body"), doFn)
	if err == nil {
		t.Fatal("expected error")
	}
	if calls.Load() != 1 {
		t.Fatalf("POST retried, calls=%d", calls.Load())
	}
}

func TestRetry_POSTWithExplicitIdempotencyKey_Retries(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 2, BaseDelay: time.Microsecond})
	calls := atomic.Int32{}
	doFn := func(_ *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("conn reset")
		}
		return respFn(200)()
	}
	req := newRetryReq(t, "POST", "body")
	req.Header.Set("Idempotency-Key", "abc123")
	_, err := rp.Do(context.Background(), req, doFn)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 attempts, got %d", calls.Load())
	}
}

func TestRetry_ExponentialBackoff_RespectsCeiling(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 5, BaseDelay: time.Microsecond, MaxDelay: 2 * time.Microsecond})
	calls := 0
	doFn := func(_ *http.Request) (*http.Response, error) { calls++; return respFn(503)() }
	start := time.Now()
	_, _ = rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn)
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("backoff exceeded ceiling: %v", time.Since(start))
	}
	if calls != 5 {
		t.Fatalf("calls=%d", calls)
	}
}

func TestRetry_RespectsContextCancel(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 10, BaseDelay: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	doFn := func(_ *http.Request) (*http.Response, error) { return respFn(503)() }
	_, err := rp.Do(ctx, newRetryReq(t, "GET", ""), doFn)
	if err == nil || !strings.Contains(err.Error(), "context") {
		t.Fatalf("err=%v", err)
	}
}

func TestRetry_BreakerOpens_AfterThreshold(t *testing.T) {
	rp := NewRetryPolicy(RetryOptions{MaxAttempts: 1, BaseDelay: time.Microsecond, BreakerThreshold: 2, BreakerCooldown: time.Minute})
	doFn := func(_ *http.Request) (*http.Response, error) { return respFn(503)() }
	for i := 0; i < 2; i++ {
		_, _ = rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn)
	}
	calls := 0
	doFn2 := func(_ *http.Request) (*http.Response, error) { calls++; return respFn(200)() }
	_, err := rp.Do(context.Background(), newRetryReq(t, "GET", ""), doFn2)
	if err == nil || !strings.Contains(err.Error(), "breaker") {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
	if calls != 0 {
		t.Fatal("breaker open must not invoke doFn")
	}
}
