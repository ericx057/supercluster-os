package adaptertest

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunErrors(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("PermissionDenied", func(t *testing.T) { testErrorCode(t, factory, core.PERMISSION_DENIED) })
	t.Run("RateLimited", func(t *testing.T) { testErrorCode(t, factory, core.RATE_LIMITED) })
	t.Run("InvalidQuery", func(t *testing.T) { testErrorCode(t, factory, core.INVALID_QUERY) })
	t.Run("SourceUnavailable", func(t *testing.T) { testErrorCode(t, factory, core.SOURCE_UNAVAILABLE) })
	t.Run("QueryTimeout", func(t *testing.T) { testErrorCode(t, factory, core.QUERY_TIMEOUT) })
	t.Run("ResultTooLarge", func(t *testing.T) { testErrorCode(t, factory, core.RESULT_TOO_LARGE) })
	t.Run("FeatureDisabled", func(t *testing.T) { testErrorCode(t, factory, core.FEATURE_DISABLED) })
	t.Run("ContextCanceled", func(t *testing.T) { testErrorCode(t, factory, core.CONTEXT_CANCELED) })
	t.Run("AdapterBudgetExceeded", func(t *testing.T) { testErrorCode(t, factory, core.ADAPTER_BUDGET_EXCEEDED) })
	t.Run("InternalError", func(t *testing.T) { testErrorCode(t, factory, core.INTERNAL_ERROR) })
	t.Run("SanitizationInvariant", func(t *testing.T) { testErrorSanitizationInvariant(t, factory) })
	t.Run("WrapPreservesCode", func(t *testing.T) { testErrorWrapPreservesCode(t, factory) })
	t.Run("NewMessage", func(t *testing.T) { testErrorNewMessage(t, factory) })
	t.Run("AllCodesHaveNames", func(t *testing.T) { testErrorAllCodesHaveNames(t, factory) })
	t.Run("RetryableClassification", func(t *testing.T) { testErrorRetryableClassification(t, factory) })
}

func testErrorCode(t *testing.T, factory func() core.Adapter, code core.ErrorCode) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   code,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)

	ctx := context.Background()
	_, err := wrapped.Query(ctx, conn, defaultQuery("users"))
	if err == nil {
		t.Fatalf("expected *core.Error with code %s, got nil", code)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != code {
		t.Fatalf("expected code %s, got %s", code, ce.Code)
	}
}

func testErrorSanitizationInvariant(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	raw := errors.New("raw-native-driver-error: value=12345")
	e := core.Wrap(core.SOURCE_UNAVAILABLE, raw)

	surface := e.Error()
	if findSubstring(surface, "raw-native-driver-error") {
		t.Errorf("Error() leaked native cause: %q", surface)
	}
	if !errors.Is(e, raw) {
		t.Errorf("errors.Is(e, raw) == false; Unwrap not working")
	}
}

func testErrorWrapPreservesCode(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	for _, code := range core.AllErrorCodes() {
		e := core.Wrap(code, nil)
		if e.Code != code {
			t.Errorf("Wrap(%s): Code = %s, want %s", code, e.Code, code)
		}
	}
}

func testErrorNewMessage(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	e := core.New(core.INVALID_QUERY, "test_message")
	if e.Code != core.INVALID_QUERY {
		t.Errorf("Code = %s, want INVALID_QUERY", e.Code)
	}
	if e.Message != "test_message" {
		t.Errorf("Message = %q, want %q", e.Message, "test_message")
	}
	if e.Error() == "" {
		t.Error("Error() returned empty string")
	}
}

func testErrorAllCodesHaveNames(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	for _, code := range core.AllErrorCodes() {
		name := code.String()
		if name == "" {
			t.Errorf("ErrorCode %d has empty String()", code)
		}
		if name == "UNKNOWN" {
			t.Errorf("ErrorCode %d has name UNKNOWN (missing from errorCodeNames)", code)
		}
	}
}

func testErrorRetryableClassification(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	retryable := []core.ErrorCode{
		core.RATE_LIMITED,
		core.QUERY_TIMEOUT,
		core.SOURCE_UNAVAILABLE,
	}
	notRetryable := []core.ErrorCode{
		core.PERMISSION_DENIED,
		core.INVALID_QUERY,
		core.FEATURE_DISABLED,
		core.INTERNAL_ERROR,
	}
	for _, code := range retryable {
		if !code.Retryable() {
			t.Errorf("%s should be retryable", code)
		}
	}
	for _, code := range notRetryable {
		if code.Retryable() {
			t.Errorf("%s should not be retryable", code)
		}
	}
}
