package core_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrorCodeCanonicalIntegerValuesAreStable(t *testing.T) {
	t.Parallel()
	want := map[core.ErrorCode]int{
		core.OK:                        0,
		core.PERMISSION_DENIED:         1,
		core.RATE_LIMITED:              2,
		core.INVALID_QUERY:             3,
		core.SOURCE_UNAVAILABLE:        4,
		core.QUERY_TIMEOUT:             5,
		core.RESULT_TOO_LARGE:          6,
		core.QUERY_TOO_EXPENSIVE:       7,
		core.SCHEMA_NOT_FOUND:          8,
		core.POLICY_TIMEOUT:            9,
		core.APPROVAL_REQUIRED:         10,
		core.APPROVAL_REJECTED:         11,
		core.APPROVAL_TIMEOUT:          12,
		core.LLM_QUERY_DENIED:          13,
		core.SCHEMA_OBJECT_GONE:        14,
		core.STREAM_ABANDONED:          15,
		core.STREAM_BACKPRESSURE:       16,
		core.ADAPTER_BUDGET_EXCEEDED:   17,
		core.SAGA_COMPENSATED:          18,
		core.QUARANTINED:               19,
		core.FEATURE_DISABLED:          20,
		core.SOURCE_NOT_FOUND:          21,
		core.CONTEXT_CANCELED:          22,
		core.INIT_ERROR:                23,
		core.SIGNATURE_REJECTED:        24,
		core.PARTIAL_RESULT:            25,
		core.TEMPLATE_NOT_FOUND:        26,
		core.TEMPLATE_PARAM_INVALID:    27,
		core.TEMPLATE_APPROVAL_INVALID: 28,
		core.SAGA_LIMIT_EXCEEDED:       29,
		core.SAGA_COMPENSATION_FAILED:  30,
		core.SAGA_STUCK:                31,
		core.INTERNAL_ERROR:            99,
	}
	for code, n := range want {
		if int(code) != n {
			t.Errorf("ErrorCode %s: have %d, want %d", code, int(code), n)
		}
	}
}

func TestEveryCanonicalErrorCodeHasAStringName(t *testing.T) {
	t.Parallel()
	for _, c := range core.AllErrorCodes() {
		s := c.String()
		if s == "" || strings.HasPrefix(s, "ErrorCode(") {
			t.Errorf("ErrorCode %d has no canonical string name", int(c))
		}
	}
}

func TestTemplateErrorCodeNamesAreWireStable(t *testing.T) {
	t.Parallel()
	want := map[core.ErrorCode]string{
		core.TEMPLATE_NOT_FOUND:        "TEMPLATE_NOT_FOUND",
		core.TEMPLATE_PARAM_INVALID:    "TEMPLATE_PARAM_INVALID",
		core.TEMPLATE_APPROVAL_INVALID: "TEMPLATE_APPROVAL_INVALID",
	}
	for code, name := range want {
		if got := code.String(); got != name {
			t.Errorf("ErrorCode %d: String() = %q, want %q", int(code), got, name)
		}
	}
}

func TestSagaErrorCodeNamesAreWireStable(t *testing.T) {
	t.Parallel()
	want := map[core.ErrorCode]string{
		core.SAGA_LIMIT_EXCEEDED:      "SAGA_LIMIT_EXCEEDED",
		core.SAGA_COMPENSATION_FAILED: "SAGA_COMPENSATION_FAILED",
		core.SAGA_STUCK:               "SAGA_STUCK",
	}
	for code, name := range want {
		if got := code.String(); got != name {
			t.Errorf("ErrorCode %d: String() = %q, want %q", int(code), got, name)
		}
	}
}

func TestErrorWrapDropsRawValuePayload(t *testing.T) {
	t.Parallel()
	const secret = "alice@example.com"
	cause := errors.New("native: " + secret)
	e := core.Wrap(core.PERMISSION_DENIED, cause, core.Field{
		Key:   "row_value",
		Value: secret,
	})

	if strings.Contains(e.Error(), secret) {
		t.Errorf("Error() leaked raw value: %q", e.Error())
	}
	if strings.Contains(e.String(), secret) {
		t.Errorf("String() leaked raw value: %q", e.String())
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if strings.Contains(string(b), secret) {
		t.Errorf("MarshalJSON leaked raw value: %s", string(b))
	}
}

func TestErrorWrapPreservesCanonicalCodeAndChain(t *testing.T) {
	t.Parallel()
	cause := errors.New("native driver: connection reset")
	e := core.Wrap(core.SOURCE_UNAVAILABLE, cause)
	if e.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("Code = %s, want SOURCE_UNAVAILABLE", e.Code)
	}
	if !errors.Is(e, e) {
		t.Errorf("errors.Is should match self")
	}
	if !errors.Is(e, cause) {
		t.Errorf("errors.Is(e, cause) should hold via Unwrap")
	}
}

func TestErrorWrapWithNilCauseIsLegal(t *testing.T) {
	t.Parallel()
	e := core.Wrap(core.PERMISSION_DENIED, nil)
	if e == nil {
		t.Fatal("Wrap returned nil for legal call")
	}
	if e.Code != core.PERMISSION_DENIED {
		t.Errorf("Code = %s, want PERMISSION_DENIED", e.Code)
	}
	if e.Unwrap() != nil {
		t.Errorf("Unwrap should be nil when cause is nil")
	}
}

func TestErrorRetryabilityMatchesSpec(t *testing.T) {
	t.Parallel()
	retryable := []core.ErrorCode{
		core.RATE_LIMITED, core.QUERY_TIMEOUT, core.SOURCE_UNAVAILABLE,
	}
	for _, c := range retryable {
		if !c.Retryable() {
			t.Errorf("%s should be retryable", c)
		}
	}
	nonRetryable := []core.ErrorCode{
		core.PERMISSION_DENIED, core.INVALID_QUERY, core.RESULT_TOO_LARGE,
		core.QUERY_TOO_EXPENSIVE, core.SCHEMA_NOT_FOUND, core.APPROVAL_REJECTED,
		core.LLM_QUERY_DENIED, core.SCHEMA_OBJECT_GONE, core.QUARANTINED,
		core.FEATURE_DISABLED,
		core.TEMPLATE_NOT_FOUND, core.TEMPLATE_PARAM_INVALID,
		core.TEMPLATE_APPROVAL_INVALID,
		core.SAGA_LIMIT_EXCEEDED, core.SAGA_COMPENSATION_FAILED,
		core.SAGA_STUCK,
	}
	for _, c := range nonRetryable {
		if c.Retryable() {
			t.Errorf("%s should NOT be retryable", c)
		}
	}
}
