package base

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

type RetryOptions struct {
	MaxAttempts      int
	BaseDelay        time.Duration
	MaxDelay         time.Duration
	BreakerThreshold int
	BreakerCooldown  time.Duration
}

type RetryPolicy struct {
	opts    RetryOptions
	breaker *circuitBreaker
}

func NewRetryPolicy(o RetryOptions) *RetryPolicy {
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 3
	}
	if o.BaseDelay <= 0 {
		o.BaseDelay = 100 * time.Millisecond
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = 5 * time.Second
	}
	if o.BreakerThreshold <= 0 {
		o.BreakerThreshold = 5
	}
	if o.BreakerCooldown <= 0 {
		o.BreakerCooldown = 30 * time.Second
	}
	return &RetryPolicy{
		opts: o,
		breaker: newCircuitBreaker(breakerConfig{
			threshold: o.BreakerThreshold,
			cooldown:  o.BreakerCooldown,
		}),
	}
}

// DoFunc: callers must supply a re-readable body when retrying.
type DoFunc func(*http.Request) (*http.Response, error)

func (p *RetryPolicy) Do(ctx context.Context, req *http.Request, doFn DoFunc) (*http.Response, error) {
	idempotent := isIdempotent(req)
	var lastResp *http.Response
	var lastErr error

	for attempt := 1; attempt <= p.opts.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastResp != nil && lastResp.Body != nil {
				_ = lastResp.Body.Close()
			}
			return nil, err
		}
		allowed, isProbe := p.breaker.allow()
		if !allowed {
			if lastResp != nil && lastResp.Body != nil {
				_ = lastResp.Body.Close()
			}
			return nil, errors.New("http_retry_breaker_open")
		}
		if attempt > 1 && req.GetBody != nil {
			body, berr := req.GetBody()
			if berr != nil {
				return nil, fmt.Errorf("http_retry_rewind_body: %w", berr)
			}
			req.Body = body
		}

		resp, err := doFn(req)

		retryable := false
		if err != nil {
			retryable = idempotent
			p.breaker.recordFailure(isProbe, true)
		} else {
			switch {
			case resp.StatusCode >= 500 || resp.StatusCode == 429:
				retryable = idempotent
				p.breaker.recordFailure(isProbe, true)
			case resp.StatusCode >= 200 && resp.StatusCode < 400:
				p.breaker.recordSuccess(isProbe)
				return resp, nil
			default:
				p.breaker.recordSuccess(isProbe)
				return resp, nil
			}
		}

		lastResp, lastErr = resp, err
		if !retryable || attempt == p.opts.MaxAttempts {
			break
		}
		if err := sleepBackoff(ctx, p.opts.BaseDelay, p.opts.MaxDelay, attempt, resp); err != nil {
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			return nil, err
		}
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
	}

	if lastErr != nil {
		return nil, fmt.Errorf("http_retry_attempts_exhausted: %w", lastErr)
	}
	return lastResp, nil
}

func isIdempotent(req *http.Request) bool {
	switch req.Method {
	case "GET", "HEAD", "OPTIONS", "PUT", "DELETE":
		return true
	}
	return req.Header.Get("Idempotency-Key") != ""
}

func sleepBackoff(ctx context.Context, base, ceiling time.Duration, attempt int, resp *http.Response) error {
	d := backoffFor(base, ceiling, attempt)
	if resp != nil {
		if v := resp.Header.Get("Retry-After"); v != "" {
			if secs, err := strconv.Atoi(v); err == nil {
				if hint := time.Duration(secs) * time.Second; hint < ceiling {
					d = hint
				}
			}
		}
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func backoffFor(base, ceiling time.Duration, attempt int) time.Duration {
	d := base
	for i := 1; i < attempt; i++ {
		d *= 2
		if d > ceiling {
			d = ceiling
			break
		}
	}
	return d
}
