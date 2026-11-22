package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCodeFor_CleaningCodes(t *testing.T) {
	cases := []struct {
		code core.ErrorCode
		want codes.Code
	}{
		{core.QUALITY_THRESHOLD_FAILED, codes.FailedPrecondition},
		{core.CLEANSE_RULE_INVALID, codes.InvalidArgument},
		{core.CLEAN_JOB_HALTED, codes.FailedPrecondition},
		{core.CLEAN_JOB_STUCK, codes.Aborted},
		{core.CLEAN_CANARY_FAILED, codes.FailedPrecondition},
		{core.CLEAN_RECONCILE_FAILED, codes.FailedPrecondition},
		{core.CLEAN_ROLLBACK_FAILED, codes.Aborted},
	}
	for _, tc := range cases {
		got := codeFor(tc.code)
		if got != tc.want {
			t.Errorf("codeFor(%v) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

func TestCodeFor_BaseCodes(t *testing.T) {
	cases := []struct {
		code core.ErrorCode
		want codes.Code
	}{
		{core.OK, codes.OK},
		{core.INVALID_QUERY, codes.InvalidArgument},
		{core.PERMISSION_DENIED, codes.PermissionDenied},
		{core.RESIDENCY_VIOLATION, codes.PermissionDenied},
		{core.SOURCE_NOT_FOUND, codes.NotFound},
		{core.SCHEMA_NOT_FOUND, codes.NotFound},
		{core.RATE_LIMITED, codes.ResourceExhausted},
		{core.QUERY_TIMEOUT, codes.DeadlineExceeded},
		{core.CONTEXT_CANCELED, codes.Canceled},
		{core.INTERNAL_ERROR, codes.Internal},
	}
	for _, tc := range cases {
		got := codeFor(tc.code)
		if got != tc.want {
			t.Errorf("codeFor(%v) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

func TestCodeFor_UnmappedCode_ReturnsInternal(t *testing.T) {
	got := codeFor(core.ErrorCode(9999))
	if got != codes.Internal {
		t.Errorf("codeFor(9999) = %v, want codes.Internal", got)
	}
}

func TestGRPCStatus_NilError_ReturnsNil(t *testing.T) {
	got := grpcStatus(nil)
	if got != nil {
		t.Errorf("grpcStatus(nil) = %v, want nil", got)
	}
}

func TestGRPCStatus_CoreError_QualityThresholdFailed(t *testing.T) {
	in := core.New(core.QUALITY_THRESHOLD_FAILED, "null rate 0.42 exceeds threshold 0.10")

	out := grpcStatus(in)
	if out == nil {
		t.Fatal("grpcStatus returned nil for *core.Error")
	}

	st, ok := status.FromError(out)
	if !ok {
		t.Fatalf("grpcStatus did not return a gRPC status error: %v", out)
	}
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("gRPC code = %v, want FailedPrecondition", st.Code())
	}

	details := st.Details()
	if len(details) != 1 {
		t.Fatalf("expected 1 detail, got %d", len(details))
	}
	env, ok := details[0].(*sdkwire.ErrorEnvelope)
	if !ok {
		t.Fatalf("detail is %T, want *sdkwire.ErrorEnvelope", details[0])
	}
	if env.Code != sdkwire.ErrorCode_ERROR_CODE_QUALITY_THRESHOLD_FAILED {
		t.Errorf("envelope Code = %v, want ERROR_CODE_QUALITY_THRESHOLD_FAILED", env.Code)
	}
	if env.Message != "null rate 0.42 exceeds threshold 0.10" {
		t.Errorf("envelope Message = %q, want original message", env.Message)
	}
}

func TestGRPCStatus_CoreError_PermissionDenied(t *testing.T) {
	in := core.New(core.PERMISSION_DENIED, "caller lacks write permission")

	out := grpcStatus(in)
	st, ok := status.FromError(out)
	if !ok {
		t.Fatalf("grpcStatus did not return a gRPC status error")
	}
	if st.Code() != codes.PermissionDenied {
		t.Errorf("gRPC code = %v, want PermissionDenied", st.Code())
	}
	details := st.Details()
	if len(details) != 1 {
		t.Fatalf("expected 1 detail, got %d", len(details))
	}
	env, ok := details[0].(*sdkwire.ErrorEnvelope)
	if !ok {
		t.Fatalf("detail is %T, want *sdkwire.ErrorEnvelope", details[0])
	}
	if env.Code != sdkwire.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
		t.Errorf("envelope Code = %v, want ERROR_CODE_PERMISSION_DENIED", env.Code)
	}
}

func TestGRPCStatus_NonCoreError_NoLeak(t *testing.T) {
	raw := errors.New("internal db credentials: password=hunter2")

	out := grpcStatus(raw)
	if out == nil {
		t.Fatal("grpcStatus returned nil for non-nil error")
	}
	st, ok := status.FromError(out)
	if !ok {
		t.Fatalf("grpcStatus did not return a gRPC status error")
	}
	if st.Code() != codes.Internal {
		t.Errorf("gRPC code = %v, want Internal", st.Code())
	}
	if st.Message() == raw.Error() {
		t.Errorf("grpcStatus leaked raw error string: %q", st.Message())
	}
	if len(st.Details()) != 0 {
		t.Errorf("expected no details for non-core error, got %d", len(st.Details()))
	}
}

func TestGRPCStatus_WrappedCoreError_ExtractedViaErrorsAs(t *testing.T) {
	coreErr := core.New(core.CLEANSE_RULE_INVALID, "bad regex in rule")
	wrapped := fmt.Errorf("wrapping: %w", coreErr)

	out := grpcStatus(wrapped)
	st, ok := status.FromError(out)
	if !ok {
		t.Fatalf("grpcStatus did not return a gRPC status error")
	}
	if st.Code() != codes.InvalidArgument {
		t.Errorf("gRPC code = %v, want InvalidArgument", st.Code())
	}
}

func TestWriteJSONError_CoreError_QualityThresholdFailed(t *testing.T) {
	in := core.New(core.QUALITY_THRESHOLD_FAILED, "null rate too high")
	w := httptest.NewRecorder()

	writeJSONError(w, in)

	if w.Code != http.StatusPreconditionFailed {
		t.Errorf("HTTP status = %d, want 412", w.Code)
	}
	var body struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode JSON body: %v", err)
	}
	if body.Code != int(core.QUALITY_THRESHOLD_FAILED) {
		t.Errorf("body.code = %d, want 38", body.Code)
	}
	if body.Message != "null rate too high" {
		t.Errorf("body.message = %q, want original message", body.Message)
	}
}

func TestWriteJSONError_CoreError_CleanseRuleInvalid(t *testing.T) {
	in := core.New(core.CLEANSE_RULE_INVALID, "unknown column ref")
	w := httptest.NewRecorder()

	writeJSONError(w, in)

	if w.Code != http.StatusBadRequest {
		t.Errorf("HTTP status = %d, want 400", w.Code)
	}
	var body struct {
		Code int `json:"code"`
	}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if body.Code != int(core.CLEANSE_RULE_INVALID) {
		t.Errorf("body.code = %d, want 39", body.Code)
	}
}

func TestWriteJSONError_NonCoreError_NoLeak(t *testing.T) {
	raw := errors.New("psql: password=hunter2")
	w := httptest.NewRecorder()

	writeJSONError(w, raw)

	if w.Code != http.StatusInternalServerError {
		t.Errorf("HTTP status = %d, want 500", w.Code)
	}
	var body struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if body.Code != int(core.INTERNAL_ERROR) {
		t.Errorf("body.code = %d, want 99 (INTERNAL_ERROR)", body.Code)
	}
	if body.Message == raw.Error() {
		t.Errorf("writeJSONError leaked raw error string: %q", body.Message)
	}
}

func TestWriteJSONError_NoRowData(t *testing.T) {
	in := core.New(core.CLEAN_JOB_HALTED, "operator halt")
	w := httptest.NewRecorder()

	writeJSONError(w, in)

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	for key := range body {
		if key != "code" && key != "message" {
			t.Errorf("unexpected key %q in JSON body — only code+message allowed", key)
		}
	}
}

func TestWriteJSONError_ContentTypeJSON(t *testing.T) {
	in := core.New(core.CLEAN_JOB_STUCK, "job stuck")
	w := httptest.NewRecorder()

	writeJSONError(w, in)

	ct := w.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
}

func TestCodeFor_FullMapping(t *testing.T) {
	cases := []struct {
		code core.ErrorCode
		want codes.Code
	}{
		{core.LLM_QUERY_DENIED, codes.PermissionDenied},
		{core.APPROVAL_REJECTED, codes.PermissionDenied},
		{core.SCHEMA_OBJECT_GONE, codes.NotFound},
		{core.TEMPLATE_NOT_FOUND, codes.NotFound},
		{core.RESULT_TOO_LARGE, codes.ResourceExhausted},
		{core.QUERY_TOO_EXPENSIVE, codes.ResourceExhausted},
		{core.ADAPTER_BUDGET_EXCEEDED, codes.ResourceExhausted},
		{core.POLICY_TIMEOUT, codes.DeadlineExceeded},
		{core.APPROVAL_TIMEOUT, codes.DeadlineExceeded},
		{core.CLASSIFIER_TIMEOUT, codes.DeadlineExceeded},
		{core.SOURCE_UNAVAILABLE, codes.Unavailable},
		{core.INIT_ERROR, codes.Unavailable},
		{core.APPROVAL_REQUIRED, codes.FailedPrecondition},
		{core.QUARANTINED, codes.FailedPrecondition},
		{core.SCHEMA_QUARANTINED, codes.FailedPrecondition},
		{core.SCHEMA_DRIFT_BLOCKED, codes.FailedPrecondition},
		{core.SIGNATURE_REJECTED, codes.FailedPrecondition},
		{core.CLEAN_CANARY_FAILED, codes.FailedPrecondition},
		{core.SAGA_COMPENSATED, codes.Aborted},
		{core.SAGA_STUCK, codes.Aborted},
		{core.SAGA_COMPENSATION_FAILED, codes.Aborted},
		{core.SAGA_STEP_FAILED, codes.Aborted},
		{core.SAGA_LIMIT_EXCEEDED, codes.Aborted},
		{core.CLEAN_ROLLBACK_FAILED, codes.Aborted},
		{core.STREAM_ABANDONED, codes.Aborted},
		{core.STREAM_BACKPRESSURE, codes.Aborted},
		{core.FEATURE_DISABLED, codes.Unimplemented},
		{core.CLASSIFIER_DISABLED, codes.Unimplemented},
		{core.PARTIAL_RESULT, codes.DataLoss},
		{core.TEMPLATE_APPROVAL_INVALID, codes.InvalidArgument},
		{core.TEMPLATE_PARAM_INVALID, codes.InvalidArgument},
	}
	for _, tc := range cases {
		got := codeFor(tc.code)
		if got != tc.want {
			t.Errorf("codeFor(%v) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

func TestHTTPStatusFor_FullMapping(t *testing.T) {
	cases := []struct {
		code core.ErrorCode
		want int
	}{
		{core.OK, 200},
		{core.INVALID_QUERY, 400},
		{core.TEMPLATE_PARAM_INVALID, 400},
		{core.CLEANSE_RULE_INVALID, 400},
		{core.TEMPLATE_APPROVAL_INVALID, 400},
		{core.CONTEXT_CANCELED, 400},
		{core.PERMISSION_DENIED, 403},
		{core.RESIDENCY_VIOLATION, 403},
		{core.LLM_QUERY_DENIED, 403},
		{core.APPROVAL_REJECTED, 403},
		{core.SOURCE_NOT_FOUND, 404},
		{core.SCHEMA_NOT_FOUND, 404},
		{core.SCHEMA_OBJECT_GONE, 404},
		{core.TEMPLATE_NOT_FOUND, 404},
		{core.RATE_LIMITED, 429},
		{core.RESULT_TOO_LARGE, 429},
		{core.QUERY_TOO_EXPENSIVE, 429},
		{core.ADAPTER_BUDGET_EXCEEDED, 429},
		{core.QUERY_TIMEOUT, 504},
		{core.POLICY_TIMEOUT, 504},
		{core.APPROVAL_TIMEOUT, 504},
		{core.CLASSIFIER_TIMEOUT, 504},
		{core.SOURCE_UNAVAILABLE, 503},
		{core.INIT_ERROR, 503},
		{core.APPROVAL_REQUIRED, 202},
		{core.QUARANTINED, 412},
		{core.SCHEMA_QUARANTINED, 412},
		{core.SCHEMA_DRIFT_BLOCKED, 412},
		{core.SIGNATURE_REJECTED, 412},
		{core.QUALITY_THRESHOLD_FAILED, 412},
		{core.CLEAN_JOB_HALTED, 412},
		{core.CLEAN_CANARY_FAILED, 412},
		{core.CLEAN_RECONCILE_FAILED, 412},
		{core.SAGA_COMPENSATED, 409},
		{core.SAGA_STUCK, 409},
		{core.SAGA_COMPENSATION_FAILED, 409},
		{core.SAGA_STEP_FAILED, 409},
		{core.SAGA_LIMIT_EXCEEDED, 409},
		{core.CLEAN_JOB_STUCK, 409},
		{core.CLEAN_ROLLBACK_FAILED, 409},
		{core.STREAM_ABANDONED, 409},
		{core.STREAM_BACKPRESSURE, 409},
		{core.FEATURE_DISABLED, 501},
		{core.CLASSIFIER_DISABLED, 501},
		{core.PARTIAL_RESULT, 206},
		{core.ErrorCode(9999), 500},
		{core.INTERNAL_ERROR, 500},
	}
	for _, tc := range cases {
		got := httpStatusFor(tc.code)
		if got != tc.want {
			t.Errorf("httpStatusFor(%v) = %d, want %d", tc.code, got, tc.want)
		}
	}
}
