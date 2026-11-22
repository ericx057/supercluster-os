package core

import (
	"encoding/json"
	"sort"
)

// ErrorCode integer values are wire-stable; renumbering breaks every audit entry and SDK envelope.
type ErrorCode int

const (
	OK                      ErrorCode = 0
	PERMISSION_DENIED       ErrorCode = 1
	RATE_LIMITED            ErrorCode = 2
	INVALID_QUERY           ErrorCode = 3
	SOURCE_UNAVAILABLE      ErrorCode = 4
	QUERY_TIMEOUT           ErrorCode = 5
	RESULT_TOO_LARGE        ErrorCode = 6
	QUERY_TOO_EXPENSIVE     ErrorCode = 7
	SCHEMA_NOT_FOUND        ErrorCode = 8
	POLICY_TIMEOUT          ErrorCode = 9
	APPROVAL_REQUIRED       ErrorCode = 10
	APPROVAL_REJECTED       ErrorCode = 11
	APPROVAL_TIMEOUT        ErrorCode = 12
	LLM_QUERY_DENIED        ErrorCode = 13
	SCHEMA_OBJECT_GONE      ErrorCode = 14
	STREAM_ABANDONED        ErrorCode = 15
	STREAM_BACKPRESSURE     ErrorCode = 16
	ADAPTER_BUDGET_EXCEEDED ErrorCode = 17
	SAGA_COMPENSATED        ErrorCode = 18
	QUARANTINED             ErrorCode = 19
	FEATURE_DISABLED        ErrorCode = 20
	SOURCE_NOT_FOUND        ErrorCode = 21
	CONTEXT_CANCELED        ErrorCode = 22
	INIT_ERROR              ErrorCode = 23
	// SIGNATURE_REJECTED: an adapter module's Ed25519 signature does not verify against the key ring.
	SIGNATURE_REJECTED ErrorCode = 24
	// PARTIAL_RESULT: a stream was deliberately truncated by a fault-injection point.
	PARTIAL_RESULT            ErrorCode = 25
	TEMPLATE_NOT_FOUND        ErrorCode = 26
	TEMPLATE_PARAM_INVALID    ErrorCode = 27
	TEMPLATE_APPROVAL_INVALID ErrorCode = 28
	SAGA_LIMIT_EXCEEDED       ErrorCode = 29
	SAGA_COMPENSATION_FAILED  ErrorCode = 30
	SAGA_STUCK                ErrorCode = 31
	SAGA_STEP_FAILED          ErrorCode = 32
	// SCHEMA_DRIFT_BLOCKED: a policy-referenced column was removed, renamed or retyped.
	SCHEMA_DRIFT_BLOCKED ErrorCode = 33
	// SCHEMA_QUARANTINED: the source's schema is quarantined (a RESTRICTED column drifted) until operator ack.
	SCHEMA_QUARANTINED  ErrorCode = 34
	CLASSIFIER_DISABLED ErrorCode = 35
	CLASSIFIER_TIMEOUT  ErrorCode = 36
	// RESIDENCY_VIOLATION is not retryable; the *Error carries a redirect-region hint as a Field key.
	RESIDENCY_VIOLATION      ErrorCode = 37
	QUALITY_THRESHOLD_FAILED ErrorCode = 38
	CLEANSE_RULE_INVALID     ErrorCode = 39
	CLEAN_JOB_HALTED         ErrorCode = 40
	CLEAN_JOB_STUCK          ErrorCode = 41
	CLEAN_CANARY_FAILED      ErrorCode = 42
	CLEAN_RECONCILE_FAILED   ErrorCode = 43
	CLEAN_ROLLBACK_FAILED    ErrorCode = 44
	INTERNAL_ERROR           ErrorCode = 99
)

// Keep in lockstep with the constant block above.
var errorCodeNames = map[ErrorCode]string{
	OK:                        "OK",
	PERMISSION_DENIED:         "PERMISSION_DENIED",
	RATE_LIMITED:              "RATE_LIMITED",
	INVALID_QUERY:             "INVALID_QUERY",
	SOURCE_UNAVAILABLE:        "SOURCE_UNAVAILABLE",
	QUERY_TIMEOUT:             "QUERY_TIMEOUT",
	RESULT_TOO_LARGE:          "RESULT_TOO_LARGE",
	QUERY_TOO_EXPENSIVE:       "QUERY_TOO_EXPENSIVE",
	SCHEMA_NOT_FOUND:          "SCHEMA_NOT_FOUND",
	POLICY_TIMEOUT:            "POLICY_TIMEOUT",
	APPROVAL_REQUIRED:         "APPROVAL_REQUIRED",
	APPROVAL_REJECTED:         "APPROVAL_REJECTED",
	APPROVAL_TIMEOUT:          "APPROVAL_TIMEOUT",
	LLM_QUERY_DENIED:          "LLM_QUERY_DENIED",
	SCHEMA_OBJECT_GONE:        "SCHEMA_OBJECT_GONE",
	STREAM_ABANDONED:          "STREAM_ABANDONED",
	STREAM_BACKPRESSURE:       "STREAM_BACKPRESSURE",
	ADAPTER_BUDGET_EXCEEDED:   "ADAPTER_BUDGET_EXCEEDED",
	SAGA_COMPENSATED:          "SAGA_COMPENSATED",
	QUARANTINED:               "QUARANTINED",
	FEATURE_DISABLED:          "FEATURE_DISABLED",
	SOURCE_NOT_FOUND:          "SOURCE_NOT_FOUND",
	CONTEXT_CANCELED:          "CONTEXT_CANCELED",
	INIT_ERROR:                "INIT_ERROR",
	SIGNATURE_REJECTED:        "SIGNATURE_REJECTED",
	PARTIAL_RESULT:            "PARTIAL_RESULT",
	TEMPLATE_NOT_FOUND:        "TEMPLATE_NOT_FOUND",
	TEMPLATE_PARAM_INVALID:    "TEMPLATE_PARAM_INVALID",
	TEMPLATE_APPROVAL_INVALID: "TEMPLATE_APPROVAL_INVALID",
	SAGA_LIMIT_EXCEEDED:       "SAGA_LIMIT_EXCEEDED",
	SAGA_COMPENSATION_FAILED:  "SAGA_COMPENSATION_FAILED",
	SAGA_STUCK:                "SAGA_STUCK",
	SAGA_STEP_FAILED:          "SAGA_STEP_FAILED",
	SCHEMA_DRIFT_BLOCKED:      "SCHEMA_DRIFT_BLOCKED",
	SCHEMA_QUARANTINED:        "SCHEMA_QUARANTINED",
	CLASSIFIER_DISABLED:       "CLASSIFIER_DISABLED",
	CLASSIFIER_TIMEOUT:        "CLASSIFIER_TIMEOUT",
	RESIDENCY_VIOLATION:       "RESIDENCY_VIOLATION",
	QUALITY_THRESHOLD_FAILED:  "QUALITY_THRESHOLD_FAILED",
	CLEANSE_RULE_INVALID:      "CLEANSE_RULE_INVALID",
	CLEAN_JOB_HALTED:          "CLEAN_JOB_HALTED",
	CLEAN_JOB_STUCK:           "CLEAN_JOB_STUCK",
	CLEAN_CANARY_FAILED:       "CLEAN_CANARY_FAILED",
	CLEAN_RECONCILE_FAILED:    "CLEAN_RECONCILE_FAILED",
	CLEAN_ROLLBACK_FAILED:     "CLEAN_ROLLBACK_FAILED",
	INTERNAL_ERROR:            "INTERNAL_ERROR",
}

func (c ErrorCode) String() string {
	if name, ok := errorCodeNames[c]; ok {
		return name
	}
	return "UNKNOWN"
}

func (c ErrorCode) Retryable() bool {
	switch c {
	case RATE_LIMITED, QUERY_TIMEOUT, SOURCE_UNAVAILABLE:
		return true
	default:
		return false
	}
}

func AllErrorCodes() []ErrorCode {
	out := make([]ErrorCode, 0, len(errorCodeNames))
	for c := range errorCodeNames {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Field: Wrap keeps only the Key; the Value never reaches String, Error or MarshalJSON.
type Field struct {
	Key   string
	Value any
}

type Error struct {
	Code ErrorCode
	// Message must not contain row values, schema details or system internals.
	Message   string
	FieldKeys []string

	// cause is preserved for errors.Is/As but never surfaced.
	cause error
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message == "" {
		return e.Code.String()
	}
	return e.Code.String() + ": " + e.Message
}

func (e *Error) String() string { return e.Error() }

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is matches the same canonical code, so errors.Is(err, core.SOURCE_UNAVAILABLE) works.
func (e *Error) Is(target error) bool {
	if e == nil {
		return target == nil
	}
	if other, ok := target.(*Error); ok {
		return e.Code == other.Code
	}
	return false
}

func (e *Error) MarshalJSON() ([]byte, error) {
	if e == nil {
		return []byte("null"), nil
	}
	return json.Marshal(struct {
		Code      string   `json:"code"`
		CodeInt   int      `json:"code_int"`
		Message   string   `json:"message"`
		Retryable bool     `json:"retryable"`
		Fields    []string `json:"fields,omitempty"`
	}{
		Code:      e.Code.String(),
		CodeInt:   int(e.Code),
		Message:   e.Message,
		Retryable: e.Code.Retryable(),
		Fields:    e.FieldKeys,
	})
}

// Wrap derives the surface message from the code, never the cause, and drops Field values.
func Wrap(code ErrorCode, cause error, fields ...Field) *Error {
	e := &Error{
		Code:    code,
		Message: code.String(),
		cause:   cause,
	}
	if len(fields) > 0 {
		keys := make([]string, 0, len(fields))
		for _, f := range fields {
			keys = append(keys, f.Key)
		}
		e.FieldKeys = keys
	}
	return e
}

// New: msg must be a static identifier; formatting values into it is a contract violation.
func New(code ErrorCode, message string) *Error {
	return &Error{Code: code, Message: message}
}

var _ error = (*Error)(nil)
