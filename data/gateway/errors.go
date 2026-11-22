package gateway

import (
	"encoding/json"
	"errors"
	"net/http"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Unmapped codes return codes.Internal (fail-closed).
func codeFor(c core.ErrorCode) codes.Code {
	switch c {
	case core.OK:
		return codes.OK

	case core.INVALID_QUERY,
		core.TEMPLATE_PARAM_INVALID,
		core.CLEANSE_RULE_INVALID:
		return codes.InvalidArgument

	// RESIDENCY_VIOLATION is a policy decision, so it maps to PermissionDenied.
	case core.PERMISSION_DENIED,
		core.RESIDENCY_VIOLATION,
		core.LLM_QUERY_DENIED,
		core.APPROVAL_REJECTED:
		return codes.PermissionDenied

	case core.SOURCE_NOT_FOUND,
		core.SCHEMA_NOT_FOUND,
		core.SCHEMA_OBJECT_GONE,
		core.TEMPLATE_NOT_FOUND:
		return codes.NotFound

	case core.RATE_LIMITED,
		core.RESULT_TOO_LARGE,
		core.QUERY_TOO_EXPENSIVE,
		core.ADAPTER_BUDGET_EXCEEDED:
		return codes.ResourceExhausted

	case core.QUERY_TIMEOUT,
		core.POLICY_TIMEOUT,
		core.APPROVAL_TIMEOUT,
		core.CLASSIFIER_TIMEOUT:
		return codes.DeadlineExceeded

	case core.CONTEXT_CANCELED:
		return codes.Canceled

	case core.SOURCE_UNAVAILABLE,
		core.INIT_ERROR:
		return codes.Unavailable

	case core.APPROVAL_REQUIRED,
		core.QUARANTINED,
		core.SCHEMA_QUARANTINED,
		core.SCHEMA_DRIFT_BLOCKED,
		core.SIGNATURE_REJECTED,
		core.QUALITY_THRESHOLD_FAILED,
		core.CLEAN_JOB_HALTED,
		core.CLEAN_CANARY_FAILED,
		core.CLEAN_RECONCILE_FAILED:
		return codes.FailedPrecondition

	case core.SAGA_COMPENSATED,
		core.SAGA_STUCK,
		core.SAGA_COMPENSATION_FAILED,
		core.SAGA_STEP_FAILED,
		core.SAGA_LIMIT_EXCEEDED,
		core.CLEAN_JOB_STUCK,
		core.CLEAN_ROLLBACK_FAILED,
		core.STREAM_ABANDONED,
		core.STREAM_BACKPRESSURE:
		return codes.Aborted

	case core.FEATURE_DISABLED,
		core.CLASSIFIER_DISABLED:
		return codes.Unimplemented

	case core.PARTIAL_RESULT:
		return codes.DataLoss

	case core.TEMPLATE_APPROVAL_INVALID:
		return codes.InvalidArgument

	case core.INTERNAL_ERROR:
		return codes.Internal

	default:
		return codes.Internal
	}
}

func HTTPStatusFor(c core.ErrorCode) int { return httpStatusFor(c) }

func httpStatusFor(c core.ErrorCode) int {
	switch c {
	case core.OK:
		return http.StatusOK

	case core.INVALID_QUERY,
		core.TEMPLATE_PARAM_INVALID,
		core.CLEANSE_RULE_INVALID,
		core.TEMPLATE_APPROVAL_INVALID:
		return http.StatusBadRequest

	case core.PERMISSION_DENIED,
		core.RESIDENCY_VIOLATION,
		core.LLM_QUERY_DENIED,
		core.APPROVAL_REJECTED:
		return http.StatusForbidden

	case core.SOURCE_NOT_FOUND,
		core.SCHEMA_NOT_FOUND,
		core.SCHEMA_OBJECT_GONE,
		core.TEMPLATE_NOT_FOUND:
		return http.StatusNotFound

	case core.RATE_LIMITED,
		core.RESULT_TOO_LARGE,
		core.QUERY_TOO_EXPENSIVE,
		core.ADAPTER_BUDGET_EXCEEDED:
		return http.StatusTooManyRequests

	case core.QUERY_TIMEOUT,
		core.POLICY_TIMEOUT,
		core.APPROVAL_TIMEOUT,
		core.CLASSIFIER_TIMEOUT:
		return http.StatusGatewayTimeout

	case core.CONTEXT_CANCELED:
		// 499 is non-standard; use 400 for compatibility.
		return http.StatusBadRequest

	case core.SOURCE_UNAVAILABLE,
		core.INIT_ERROR:
		return http.StatusServiceUnavailable

	case core.APPROVAL_REQUIRED:
		return http.StatusAccepted

	case core.QUARANTINED,
		core.SCHEMA_QUARANTINED,
		core.SCHEMA_DRIFT_BLOCKED,
		core.SIGNATURE_REJECTED,
		core.QUALITY_THRESHOLD_FAILED,
		core.CLEAN_JOB_HALTED,
		core.CLEAN_CANARY_FAILED,
		core.CLEAN_RECONCILE_FAILED:
		return http.StatusPreconditionFailed

	case core.SAGA_COMPENSATED,
		core.SAGA_STUCK,
		core.SAGA_COMPENSATION_FAILED,
		core.SAGA_STEP_FAILED,
		core.SAGA_LIMIT_EXCEEDED,
		core.CLEAN_JOB_STUCK,
		core.CLEAN_ROLLBACK_FAILED,
		core.STREAM_ABANDONED,
		core.STREAM_BACKPRESSURE:
		return http.StatusConflict

	case core.FEATURE_DISABLED,
		core.CLASSIFIER_DISABLED:
		return http.StatusNotImplemented

	case core.PARTIAL_RESULT:
		return http.StatusPartialContent

	default:
		return http.StatusInternalServerError
	}
}

func grpcStatus(err error) error {
	if err == nil {
		return nil
	}

	var coreErr *core.Error
	if errors.As(err, &coreErr) {
		grpcCode := codeFor(coreErr.Code)
		st := status.New(grpcCode, coreErr.Message)
		env := &sdkwire.ErrorEnvelope{
			Code:      sdkwire.ErrorCode(coreErr.Code),
			Message:   coreErr.Message,
			Retryable: coreErr.Code.Retryable(),
		}
		stWithDetails, detailErr := st.WithDetails(env)
		if detailErr != nil {
			// WithDetails fails only on proto marshalling; fall back rather than panic.
			return st.Err()
		}
		return stWithDetails.Err()
	}

	// The raw error string never reaches the caller.
	return status.Error(codes.Internal, "internal error")
}

func writeJSONError(w http.ResponseWriter, err error) {
	code := core.INTERNAL_ERROR
	msg := "internal error"

	var coreErr *core.Error
	if errors.As(err, &coreErr) {
		code = coreErr.Code
		msg = coreErr.Message
	}

	body := struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}{
		Code:    int(code),
		Message: msg,
	}

	status := httpStatusFor(code)
	if status == http.StatusTooManyRequests {
		// Static retry hint: core.Error carries no structured details to derive one from.
		w.Header().Set("Retry-After", "1")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	// The header is already committed, so encode errors are ignored.
	_ = json.NewEncoder(w).Encode(body)
}
