package sdk

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestFromError_Nil_ReturnsNil(t *testing.T) {
	t.Parallel()
	if got := FromError(nil); got != nil {
		t.Fatalf("FromError(nil) = %v, want nil", got)
	}
}

func TestFromError_ResultTooLarge_TypedException(t *testing.T) {
	t.Parallel()
	in := core.New(core.RESULT_TOO_LARGE, "limiter_cap_exceeded")
	out := FromError(in)
	if out == nil {
		t.Fatal("FromError returned nil")
	}
	rt, ok := out.(*ResultTooLarge)
	if !ok {
		t.Fatalf("got %T, want *ResultTooLarge", out)
	}
	if rt.Reason != "limiter_cap_exceeded" {
		t.Fatalf("Reason = %q, want limiter_cap_exceeded", rt.Reason)
	}
}

func TestFromError_RateLimited_TypedException(t *testing.T) {
	t.Parallel()
	in := core.New(core.RATE_LIMITED, "stream_concurrency_exceeded")
	out := FromError(in)
	rl, ok := out.(*RateLimited)
	if !ok {
		t.Fatalf("got %T, want *RateLimited", out)
	}
	if rl.Reason != "stream_concurrency_exceeded" {
		t.Fatalf("Reason = %q, want stream_concurrency_exceeded", rl.Reason)
	}
}

func TestFromError_Quarantined_TypedException(t *testing.T) {
	t.Parallel()
	in := core.New(core.QUARANTINED, "policy_quarantine")
	out := FromError(in)
	q, ok := out.(*Quarantined)
	if !ok {
		t.Fatalf("got %T, want *Quarantined", out)
	}
	if q.Reason != "policy_quarantine" {
		t.Fatalf("Reason = %q, want policy_quarantine", q.Reason)
	}
}

func TestFromError_OtherCoreError_PassesThrough(t *testing.T) {
	t.Parallel()
	in := core.New(core.INVALID_QUERY, "bad_filter")
	out := FromError(in)
	if out != in {
		t.Fatalf("non-mapped code mutated; got %v, want pass-through", out)
	}
}

func TestFromError_NonCoreError_PassesThrough(t *testing.T) {
	t.Parallel()
	in := errors.New("network")
	if out := FromError(in); out != in {
		t.Fatalf("non-core err mutated; got %v, want pass-through", out)
	}
}

func TestResultTooLarge_Error_IncludesCodeAndReason(t *testing.T) {
	t.Parallel()
	e := &ResultTooLarge{Reason: "limiter_cap_exceeded", Continuation: "AQAAAAAAAAA"}
	got := e.Error()
	want := "result_too_large: limiter_cap_exceeded"
	if got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestRateLimited_Error_IncludesCodeAndReason(t *testing.T) {
	t.Parallel()
	e := &RateLimited{Reason: "stream_concurrency_exceeded"}
	if got, want := e.Error(), "rate_limited: stream_concurrency_exceeded"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestQuarantined_Error_IncludesCodeAndReason(t *testing.T) {
	t.Parallel()
	e := &Quarantined{Reason: "policy_quarantine"}
	if got, want := e.Error(), "quarantined: policy_quarantine"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestExceptions_Unwrap_PreservesCoreError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		code core.ErrorCode
	}{
		{"ResultTooLarge", core.RESULT_TOO_LARGE},
		{"RateLimited", core.RATE_LIMITED},
		{"Quarantined", core.QUARANTINED},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			src := core.New(c.code, "x")
			wrapped := FromError(src)
			if !errors.Is(wrapped, src) {
				t.Fatalf("%s.Unwrap does not chain to source", c.name)
			}
		})
	}
}

func TestResultTooLarge_Continuation_RoundTrip(t *testing.T) {
	t.Parallel()
	e := &ResultTooLarge{Continuation: "AQIDBAU"}
	if got := e.GetContinuation(); got != "AQIDBAU" {
		t.Fatalf("GetContinuation() = %q, want AQIDBAU", got)
	}
}

func TestRateLimited_RetryAfter_RoundTrip(t *testing.T) {
	t.Parallel()
	e := &RateLimited{RetryAfterMs: 500}
	if got := e.GetRetryAfterMs(); got != 500 {
		t.Fatalf("GetRetryAfterMs() = %d, want 500", got)
	}
}
