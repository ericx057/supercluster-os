package sdk

import core "github.com/ericx057/supercluster-dataplane/data/adapter/core"

// True aliases of core types: values pass between sdk and core without conversion.
type (
	Adapter          = core.Adapter
	Query            = core.Query
	Mutation         = core.Mutation
	Result           = core.Result
	Schema           = core.Schema
	Capabilities     = core.Capabilities
	Health           = core.Health
	ConnectionConfig = core.ConnectionConfig
	FilterDoc        = core.FilterDoc
	FilterValue      = core.FilterValue
	SortClause       = core.SortClause
	Connection       = core.Connection
	ErrorCode        = core.ErrorCode
	Error            = core.Error
	ConsistencyModel = core.ConsistencyModel
	AdapterID        = core.AdapterID
	Field            = core.Field
)

// Error codes share core's wire values.
const (
	OK                        = core.OK
	PERMISSION_DENIED         = core.PERMISSION_DENIED
	RATE_LIMITED              = core.RATE_LIMITED
	INVALID_QUERY             = core.INVALID_QUERY
	SOURCE_UNAVAILABLE        = core.SOURCE_UNAVAILABLE
	QUERY_TIMEOUT             = core.QUERY_TIMEOUT
	RESULT_TOO_LARGE          = core.RESULT_TOO_LARGE
	QUERY_TOO_EXPENSIVE       = core.QUERY_TOO_EXPENSIVE
	SCHEMA_NOT_FOUND          = core.SCHEMA_NOT_FOUND
	POLICY_TIMEOUT            = core.POLICY_TIMEOUT
	APPROVAL_REQUIRED         = core.APPROVAL_REQUIRED
	APPROVAL_REJECTED         = core.APPROVAL_REJECTED
	APPROVAL_TIMEOUT          = core.APPROVAL_TIMEOUT
	LLM_QUERY_DENIED          = core.LLM_QUERY_DENIED
	SCHEMA_OBJECT_GONE        = core.SCHEMA_OBJECT_GONE
	STREAM_ABANDONED          = core.STREAM_ABANDONED
	STREAM_BACKPRESSURE       = core.STREAM_BACKPRESSURE
	ADAPTER_BUDGET_EXCEEDED   = core.ADAPTER_BUDGET_EXCEEDED
	SAGA_COMPENSATED          = core.SAGA_COMPENSATED
	QUARANTINED               = core.QUARANTINED
	FEATURE_DISABLED          = core.FEATURE_DISABLED
	SOURCE_NOT_FOUND          = core.SOURCE_NOT_FOUND
	CONTEXT_CANCELED          = core.CONTEXT_CANCELED
	INIT_ERROR                = core.INIT_ERROR
	SIGNATURE_REJECTED        = core.SIGNATURE_REJECTED
	PARTIAL_RESULT            = core.PARTIAL_RESULT
	INTERNAL_ERROR            = core.INTERNAL_ERROR
	TEMPLATE_NOT_FOUND        = core.TEMPLATE_NOT_FOUND
	TEMPLATE_PARAM_INVALID    = core.TEMPLATE_PARAM_INVALID
	TEMPLATE_APPROVAL_INVALID = core.TEMPLATE_APPROVAL_INVALID
	SAGA_LIMIT_EXCEEDED       = core.SAGA_LIMIT_EXCEEDED
	SAGA_COMPENSATION_FAILED  = core.SAGA_COMPENSATION_FAILED
	SAGA_STUCK                = core.SAGA_STUCK
	SAGA_STEP_FAILED          = core.SAGA_STEP_FAILED
	SCHEMA_DRIFT_BLOCKED      = core.SCHEMA_DRIFT_BLOCKED
	SCHEMA_QUARANTINED        = core.SCHEMA_QUARANTINED
	CLASSIFIER_DISABLED       = core.CLASSIFIER_DISABLED
	CLASSIFIER_TIMEOUT        = core.CLASSIFIER_TIMEOUT
	RESIDENCY_VIOLATION       = core.RESIDENCY_VIOLATION
	QUALITY_THRESHOLD_FAILED  = core.QUALITY_THRESHOLD_FAILED
	CLEANSE_RULE_INVALID      = core.CLEANSE_RULE_INVALID
	CLEAN_JOB_HALTED          = core.CLEAN_JOB_HALTED
	CLEAN_JOB_STUCK           = core.CLEAN_JOB_STUCK
	CLEAN_CANARY_FAILED       = core.CLEAN_CANARY_FAILED
	CLEAN_RECONCILE_FAILED    = core.CLEAN_RECONCILE_FAILED
	CLEAN_ROLLBACK_FAILED     = core.CLEAN_ROLLBACK_FAILED
)

func Wrap(code ErrorCode, cause error, fields ...Field) *Error {
	return core.Wrap(code, cause, fields...)
}

func New(code ErrorCode, message string) *Error {
	return core.New(code, message)
}
