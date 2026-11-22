package bigquery

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/api/googleapi"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestTranslate(t *testing.T) {
	t.Parallel()

	arbitrary := errors.New("arbitrary driver error")

	tests := []struct {
		name     string
		in       error
		wantCode core.ErrorCode
		wantNil  bool
	}{
		{
			name:     "nil_in_returns_nil",
			in:       nil,
			wantCode: core.OK,
			wantNil:  true,
		},
		{
			name:     "googleapi_403_denied_to_PERMISSION_DENIED",
			in:       &googleapi.Error{Code: 403, Message: "denied"},
			wantCode: core.PERMISSION_DENIED,
		},
		{
			name:     "googleapi_401_to_PERMISSION_DENIED",
			in:       &googleapi.Error{Code: 401, Message: "unauthorized"},
			wantCode: core.PERMISSION_DENIED,
		},
		{
			name:     "googleapi_404_to_SCHEMA_NOT_FOUND",
			in:       &googleapi.Error{Code: 404, Message: "not found"},
			wantCode: core.SCHEMA_NOT_FOUND,
		},
		{
			name:     "googleapi_429_to_RATE_LIMITED",
			in:       &googleapi.Error{Code: 429, Message: "too many"},
			wantCode: core.RATE_LIMITED,
		},
		{
			name:     "googleapi_408_to_QUERY_TIMEOUT",
			in:       &googleapi.Error{Code: 408, Message: "request timeout"},
			wantCode: core.QUERY_TIMEOUT,
		},
		{
			name:     "googleapi_504_to_QUERY_TIMEOUT",
			in:       &googleapi.Error{Code: 504, Message: "gateway timeout"},
			wantCode: core.QUERY_TIMEOUT,
		},
		{
			name:     "googleapi_400_syntax_to_INVALID_QUERY",
			in:       &googleapi.Error{Code: 400, Message: "syntax error"},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "googleapi_400_invalid_to_INVALID_QUERY",
			in:       &googleapi.Error{Code: 400, Message: "invalid"},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "googleapi_503_to_SOURCE_UNAVAILABLE",
			in:       &googleapi.Error{Code: 503, Message: "service unavailable"},
			wantCode: core.SOURCE_UNAVAILABLE,
		},
		{
			name:     "googleapi_502_to_SOURCE_UNAVAILABLE",
			in:       &googleapi.Error{Code: 502, Message: "bad gateway"},
			wantCode: core.SOURCE_UNAVAILABLE,
		},
		{
			name:     "googleapi_500_to_INTERNAL_ERROR",
			in:       &googleapi.Error{Code: 500, Message: "internal"},
			wantCode: core.INTERNAL_ERROR,
		},
		{
			name:     "context_DeadlineExceeded_to_QUERY_TIMEOUT",
			in:       context.DeadlineExceeded,
			wantCode: core.QUERY_TIMEOUT,
		},
		{
			name:     "context_Canceled_to_CONTEXT_CANCELED",
			in:       context.Canceled,
			wantCode: core.CONTEXT_CANCELED,
		},
		{
			name:     "arbitrary_to_INTERNAL_ERROR",
			in:       arbitrary,
			wantCode: core.INTERNAL_ERROR,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := Translate(tt.in)

			if tt.wantNil {
				if got != nil {
					t.Fatalf("Translate(nil) = %v, want nil", got)
				}
				return
			}

			if got == nil {
				t.Fatalf("Translate(%v) = nil, want *core.Error", tt.in)
			}

			var ce *core.Error
			if !errors.As(got, &ce) {
				t.Fatalf("Translate(%v) = %T, want *core.Error", tt.in, got)
			}
			if ce.Code != tt.wantCode {
				t.Fatalf("Translate(%v).Code = %v, want %v", tt.in, ce.Code, tt.wantCode)
			}

			if !errors.Is(got, tt.in) {
				t.Fatalf("errors.Is(Translate(%v), %v) = false, want true", tt.in, tt.in)
			}
		})
	}
}

func TestTranslate_GoogleapiMessageContainsPrefix(t *testing.T) {
	t.Parallel()

	src := &googleapi.Error{Code: 503, Message: "service unavailable"}
	got := Translate(src)
	if got == nil {
		t.Fatalf("Translate(%v) = nil, want *core.Error", src)
	}
	msg := got.Error()
	if !strings.Contains(strings.ToLower(msg), "bigquery:") {
		t.Fatalf("Translate(%v).Error() = %q, want message containing %q", src, msg, "bigquery:")
	}
}

func TestTranslate_ContextMessageContainsPrefix(t *testing.T) {
	t.Parallel()

	got := Translate(context.DeadlineExceeded)
	if got == nil {
		t.Fatalf("Translate(DeadlineExceeded) = nil, want *core.Error")
	}
	msg := got.Error()
	if !strings.Contains(strings.ToLower(msg), "bigquery:") {
		t.Fatalf("Translate surface = %q, want message containing %q", msg, "bigquery:")
	}
}

func TestTranslate_WrappedGoogleapi(t *testing.T) {
	t.Parallel()

	src := &googleapi.Error{Code: 429, Message: "too many requests"}
	wrapped := errors.Join(errors.New("driver call failed"), src)

	got := Translate(wrapped)
	if got == nil {
		t.Fatalf("Translate(wrapped) = nil, want *core.Error")
	}
	var ce *core.Error
	if !errors.As(got, &ce) {
		t.Fatalf("Translate(wrapped) = %T, want *core.Error", got)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Fatalf("Translate(wrapped).Code = %v, want RATE_LIMITED", ce.Code)
	}
	if !errors.Is(got, src) {
		t.Fatalf("errors.Is(Translate(wrapped), src) = false, want true")
	}
}

func TestTranslate_WrappedContext(t *testing.T) {
	t.Parallel()

	wrapped := errors.Join(errors.New("query stage"), context.Canceled)
	got := Translate(wrapped)
	if got == nil {
		t.Fatalf("Translate(wrapped) = nil, want *core.Error")
	}
	var ce *core.Error
	if !errors.As(got, &ce) {
		t.Fatalf("Translate(wrapped) = %T, want *core.Error", got)
	}
	if ce.Code != core.CONTEXT_CANCELED {
		t.Fatalf("Translate(wrapped).Code = %v, want CONTEXT_CANCELED", ce.Code)
	}
}

func TestTranslate_UnknownHTTPCodeFallsThrough(t *testing.T) {
	t.Parallel()

	src := &googleapi.Error{Code: 418, Message: "teapot"}
	got := Translate(src)
	if got == nil {
		t.Fatalf("Translate(teapot) = nil, want *core.Error")
	}
	var ce *core.Error
	if !errors.As(got, &ce) {
		t.Fatalf("Translate(teapot) = %T, want *core.Error", got)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("Translate(teapot).Code = %v, want INTERNAL_ERROR", ce.Code)
	}
}
