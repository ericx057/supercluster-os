package dynamodb_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func translate(err error) *core.Error {
	m := dyn.NewErrMap()
	out := m.Translate(err)
	if out == nil {
		return nil
	}
	var ce *core.Error
	if !errors.As(out, &ce) {
		return nil
	}
	return ce
}

func wrap(err error) *core.Error {
	m := dyn.NewErrMap()
	out := m.Wrap(err)
	if out == nil {
		return nil
	}
	var ce *core.Error
	if !errors.As(out, &ce) {
		return nil
	}
	return ce
}

func TestDynamoDB_ErrMap_AWSCodes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		code        string
		want        core.ErrorCode
		retryHinted bool
		why         string
	}{
		{"ProvisionedThroughputExceededException", core.RATE_LIMITED, true, "throughput exceeded"},
		{"ThrottlingException", core.RATE_LIMITED, true, "generic throttle"},
		{"RequestLimitExceeded", core.RATE_LIMITED, true, "account-wide rate limit"},
		{"ResourceNotFoundException", core.SCHEMA_NOT_FOUND, false, "missing table"},
		{"ConditionalCheckFailedException", core.INVALID_QUERY, false, "optimistic concurrency"},
		{"TransactionCanceledException", core.INVALID_QUERY, false, "txn cancelled"},
		{"TransactionConflictException", core.INVALID_QUERY, false, "txn conflict"},
		{"ValidationException", core.INVALID_QUERY, false, "bad request"},
		{"AccessDeniedException", core.PERMISSION_DENIED, false, "IAM denied"},
		{"UnrecognizedClientException", core.PERMISSION_DENIED, false, "bad credentials"},
		{"InternalServerError", core.SOURCE_UNAVAILABLE, false, "5xx from DDB"},
		{"ItemCollectionSizeLimitExceededException", core.RESULT_TOO_LARGE, false, "LSI item collection too big"},
		{"ServiceUnavailableException", core.SOURCE_UNAVAILABLE, false, "5xx unavailable"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.code, func(t *testing.T) {
			t.Parallel()
			var retry time.Duration
			if tc.retryHinted {
				retry = 250 * time.Millisecond
			}
			err := dyn.NewAWSAPIErr(tc.code, tc.why, retry)
			got := translate(err)
			if got == nil {
				t.Fatalf("translate(%s) returned nil", tc.code)
			}
			if got.Code != tc.want {
				t.Fatalf("translate(%s).Code = %v, want %v", tc.code, got.Code, tc.want)
			}
			if tc.retryHinted {
				wantKey := "retry_after"
				found := false
				for _, k := range got.FieldKeys {
					if k == wantKey {
						found = true
						break
					}
				}
				if !found {
					t.Fatalf("translate(%s).FieldKeys = %v, want to contain %q",
						tc.code, got.FieldKeys, wantKey)
				}
			}
		})
	}
}

func TestDynamoDB_ErrMap_RetryHint_FloorsToOneSecond(t *testing.T) {
	t.Parallel()
	err := dyn.NewAWSAPIErr("ThrottlingException", "msg", 0)
	got := translate(err)
	if got == nil {
		t.Fatal("translate returned nil")
	}
	if got.Code != core.RATE_LIMITED {
		t.Fatalf("Code = %v, want RATE_LIMITED", got.Code)
	}
	found := false
	for _, k := range got.FieldKeys {
		if k == "retry_after" {
			found = true
		}
	}
	if !found {
		t.Fatalf("FieldKeys = %v, want retry_after (floor 1s)", got.FieldKeys)
	}
}

func TestDynamoDB_ErrMap_ClassifiesWrappedAWSError(t *testing.T) {
	t.Parallel()
	raw := dyn.NewAWSAPIErr("ConditionalCheckFailedException", "msg", 0)
	wrapped := fmt.Errorf("PutItem: %w", raw)
	got := translate(wrapped)
	if got == nil {
		t.Fatal("translate returned nil")
	}
	if got.Code != core.INVALID_QUERY {
		t.Fatalf("Code = %v, want INVALID_QUERY (CONFLICT category)", got.Code)
	}
}

func TestDynamoDB_ErrMap_ContextSentinels(t *testing.T) {
	t.Parallel()
	if got := translate(context.Canceled); got == nil || got.Code != core.QUERY_TIMEOUT {
		t.Fatalf("Canceled → %v, want QUERY_TIMEOUT", got)
	}
	if got := translate(context.DeadlineExceeded); got == nil || got.Code != core.QUERY_TIMEOUT {
		t.Fatalf("DeadlineExceeded → %v, want QUERY_TIMEOUT", got)
	}
}

func TestDynamoDB_ErrMap_WrappedContextSentinels(t *testing.T) {
	t.Parallel()
	w := fmt.Errorf("dial: %w", context.DeadlineExceeded)
	if got := translate(w); got == nil || got.Code != core.QUERY_TIMEOUT {
		t.Fatalf("wrapped DeadlineExceeded → %v, want QUERY_TIMEOUT", got)
	}
}

func TestDynamoDB_ErrMap_NilIsNil(t *testing.T) {
	t.Parallel()
	m := dyn.NewErrMap()
	if got := m.Translate(nil); got != nil {
		t.Fatalf("Translate(nil) = %v, want nil", got)
	}
	if got := m.Wrap(nil); got != nil {
		t.Fatalf("Wrap(nil) = %v, want nil", got)
	}
}

func TestDynamoDB_ErrMap_AlreadyCanonical_PassThrough(t *testing.T) {
	t.Parallel()
	src := core.New(core.INVALID_QUERY, "dynamodb_config_region_required")
	got := translate(src)
	if got == nil {
		t.Fatal("translate returned nil for canonical *core.Error")
	}
	if got.Code != core.INVALID_QUERY {
		t.Fatalf("Code = %v, want INVALID_QUERY", got.Code)
	}
	if got.Message != "dynamodb_config_region_required" {
		t.Fatalf("Message = %q, want dynamodb_config_region_required", got.Message)
	}
	if got2 := wrap(src); got2 == nil || got2.Code != core.INVALID_QUERY || got2.Message != "dynamodb_config_region_required" {
		t.Fatalf("wrap pass-through = %+v, want INVALID_QUERY/dynamodb_config_region_required", got2)
	}
}

func TestDynamoDB_ErrMap_WrappedCanonical_PassThrough(t *testing.T) {
	t.Parallel()
	src := core.New(core.SCHEMA_NOT_FOUND, "thing_missing")
	wrapped := fmt.Errorf("ctx: %w", src)
	got := translate(wrapped)
	if got == nil {
		t.Fatal("translate returned nil for wrapped *core.Error")
	}
	if got.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("Code = %v, want SCHEMA_NOT_FOUND (NOT_FOUND category)", got.Code)
	}
	if got.Message != "thing_missing" {
		t.Fatalf("Message = %q, want thing_missing", got.Message)
	}
}

func TestDynamoDB_ErrMap_Unmapped_StableTokenAndCausePreserved(t *testing.T) {
	t.Parallel()
	raw := fmt.Errorf("random io error")
	out := dyn.NewErrMap().Translate(raw)
	if out == nil {
		t.Fatal("Translate returned nil for unmapped error")
	}
	var ce *core.Error
	if !errors.As(out, &ce) {
		t.Fatalf("Translate(%T) → %T, want *core.Error", raw, out)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "dynamodb_internal_unmapped" {
		t.Fatalf("Message = %q, want dynamodb_internal_unmapped (stable token)", ce.Message)
	}
	if u := errors.Unwrap(ce); u == nil || u.Error() != raw.Error() {
		t.Fatalf("Unwrap = %v, want %v", u, raw)
	}
}

func TestDynamoDB_ErrMap_UnknownAWSCodeIsInternalError(t *testing.T) {
	t.Parallel()
	raw := dyn.NewAWSAPIErr("FutureAWSException", "msg", 0)
	got := translate(raw)
	if got == nil {
		t.Fatal("translate returned nil")
	}
	if got.Code != core.INTERNAL_ERROR {
		t.Fatalf("Code = %v, want INTERNAL_ERROR", got.Code)
	}
	if got.Message != "dynamodb_internal_unmapped" {
		t.Fatalf("Message = %q, want dynamodb_internal_unmapped", got.Message)
	}
}
