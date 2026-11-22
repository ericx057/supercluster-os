package sdkwire

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

func queryOperationToWire(o core.Operation) Query_Operation {
	switch o {
	case core.OperationSelect:
		return Query_OPERATION_SELECT
	case core.OperationGet:
		return Query_OPERATION_GET
	case core.OperationScan:
		return Query_OPERATION_SCAN
	case core.OperationCount:
		return Query_OPERATION_COUNT
	default:
		return Query_OPERATION_UNSPECIFIED
	}
}

func queryOperationFromWire(w Query_Operation) core.Operation {
	switch w {
	case Query_OPERATION_SELECT:
		return core.OperationSelect
	case Query_OPERATION_GET:
		return core.OperationGet
	case Query_OPERATION_SCAN:
		return core.OperationScan
	case Query_OPERATION_COUNT:
		return core.OperationCount
	default:
		return core.OperationUnspecified
	}
}

func mutationVerbToWire(v core.MutationVerb) Mutation_Verb {
	switch v {
	case core.MutationVerbInsert:
		return Mutation_VERB_INSERT
	case core.MutationVerbUpdate:
		return Mutation_VERB_UPDATE
	case core.MutationVerbUpsert:
		return Mutation_VERB_UPSERT
	case core.MutationVerbDelete:
		return Mutation_VERB_DELETE
	default:
		return Mutation_VERB_UNSPECIFIED
	}
}

func mutationVerbFromWire(w Mutation_Verb) core.MutationVerb {
	switch w {
	case Mutation_VERB_INSERT:
		return core.MutationVerbInsert
	case Mutation_VERB_UPDATE:
		return core.MutationVerbUpdate
	case Mutation_VERB_UPSERT:
		return core.MutationVerbUpsert
	case Mutation_VERB_DELETE:
		return core.MutationVerbDelete
	default:
		return core.MutationVerbUnspecified
	}
}

func filterOpToWire(o core.FilterOp) FilterOp {
	switch o {
	case core.FilterOpEq:
		return FILTER_OP_EQ
	case core.FilterOpNe:
		return FILTER_OP_NE
	case core.FilterOpLt:
		return FILTER_OP_LT
	case core.FilterOpLe:
		return FILTER_OP_LE
	case core.FilterOpGt:
		return FILTER_OP_GT
	case core.FilterOpGe:
		return FILTER_OP_GE
	case core.FilterOpIn:
		return FILTER_OP_IN
	case core.FilterOpNotIn:
		return FILTER_OP_NOT_IN
	case core.FilterOpAnd:
		return FILTER_OP_AND
	case core.FilterOpOr:
		return FILTER_OP_OR
	case core.FilterOpNot:
		return FILTER_OP_NOT
	case core.FilterOpExists:
		return FILTER_OP_EXISTS
	case core.FilterOpRegex:
		return FILTER_OP_REGEX
	case core.FilterOpBetween:
		return FILTER_OP_BETWEEN
	default:
		return FILTER_OP_UNSPECIFIED
	}
}

func filterOpFromWire(w FilterOp) core.FilterOp {
	switch w {
	case FILTER_OP_EQ:
		return core.FilterOpEq
	case FILTER_OP_NE:
		return core.FilterOpNe
	case FILTER_OP_LT:
		return core.FilterOpLt
	case FILTER_OP_LE:
		return core.FilterOpLe
	case FILTER_OP_GT:
		return core.FilterOpGt
	case FILTER_OP_GE:
		return core.FilterOpGe
	case FILTER_OP_IN:
		return core.FilterOpIn
	case FILTER_OP_NOT_IN:
		return core.FilterOpNotIn
	case FILTER_OP_AND:
		return core.FilterOpAnd
	case FILTER_OP_OR:
		return core.FilterOpOr
	case FILTER_OP_NOT:
		return core.FilterOpNot
	case FILTER_OP_EXISTS:
		return core.FilterOpExists
	case FILTER_OP_REGEX:
		return core.FilterOpRegex
	case FILTER_OP_BETWEEN:
		return core.FilterOpBetween
	default:
		return core.FilterOpUnspecified
	}
}

func filterKindToWire(k core.FilterKind) FilterValue_Kind {
	switch k {
	case core.FilterKindNull:
		return FilterValue_KIND_NULL
	case core.FilterKindString:
		return FilterValue_KIND_STRING
	case core.FilterKindInt64:
		return FilterValue_KIND_INT64
	case core.FilterKindFloat64:
		return FilterValue_KIND_FLOAT64
	case core.FilterKindBool:
		return FilterValue_KIND_BOOL
	case core.FilterKindBytes:
		return FilterValue_KIND_BYTES
	case core.FilterKindTime:
		return FilterValue_KIND_TIME
	default:
		return FilterValue_KIND_UNSPECIFIED
	}
}

func filterKindFromWire(w FilterValue_Kind) core.FilterKind {
	switch w {
	case FilterValue_KIND_NULL:
		return core.FilterKindNull
	case FilterValue_KIND_STRING:
		return core.FilterKindString
	case FilterValue_KIND_INT64:
		return core.FilterKindInt64
	case FilterValue_KIND_FLOAT64:
		return core.FilterKindFloat64
	case FilterValue_KIND_BOOL:
		return core.FilterKindBool
	case FilterValue_KIND_BYTES:
		return core.FilterKindBytes
	case FilterValue_KIND_TIME:
		return core.FilterKindTime
	default:
		return core.FilterKindUnspecified
	}
}

func sortDirectionToWire(d core.SortDirection) SortClause_Direction {
	switch d {
	case core.SortDesc:
		return SortClause_DIRECTION_DESC
	default:
		return SortClause_DIRECTION_ASC
	}
}

// Proto3 cannot tell unset from 0, so DIRECTION_UNSPECIFIED decodes as ascending.
func sortDirectionFromWire(w SortClause_Direction) core.SortDirection {
	switch w {
	case SortClause_DIRECTION_DESC:
		return core.SortDesc
	default:
		return core.SortAsc
	}
}

func consistencyToWire(c core.ConsistencyModel) ConsistencyModel {
	switch c {
	case core.ConsistencyLinearizable:
		return CONSISTENCY_LINEARIZABLE
	case core.ConsistencyStrong:
		return CONSISTENCY_STRONG
	case core.ConsistencySnapshot:
		return CONSISTENCY_SNAPSHOT
	case core.ConsistencyRepeatableRead:
		return CONSISTENCY_REPEATABLE_READ
	case core.ConsistencyReadCommitted:
		return CONSISTENCY_READ_COMMITTED
	case core.ConsistencyBoundedStaleness:
		return CONSISTENCY_BOUNDED_STALENESS
	case core.ConsistencyReadAfterWrite:
		return CONSISTENCY_READ_AFTER_WRITE
	case core.ConsistencyEventual:
		return CONSISTENCY_EVENTUAL
	default:
		return CONSISTENCY_UNSPECIFIED
	}
}

func consistencyFromWire(w ConsistencyModel) core.ConsistencyModel {
	switch w {
	case CONSISTENCY_LINEARIZABLE:
		return core.ConsistencyLinearizable
	case CONSISTENCY_STRONG:
		return core.ConsistencyStrong
	case CONSISTENCY_SNAPSHOT:
		return core.ConsistencySnapshot
	case CONSISTENCY_REPEATABLE_READ:
		return core.ConsistencyRepeatableRead
	case CONSISTENCY_READ_COMMITTED:
		return core.ConsistencyReadCommitted
	case CONSISTENCY_BOUNDED_STALENESS:
		return core.ConsistencyBoundedStaleness
	case CONSISTENCY_READ_AFTER_WRITE:
		return core.ConsistencyReadAfterWrite
	case CONSISTENCY_EVENTUAL:
		return core.ConsistencyEventual
	default:
		return core.ConsistencyUnspecified
	}
}

// Unknown codes map to INTERNAL_ERROR in both directions, never to OK.
func errorCodeToWire(c core.ErrorCode) ErrorCode {
	switch c {
	case core.OK:
		return ERROR_CODE_OK
	case core.PERMISSION_DENIED:
		return ERROR_CODE_PERMISSION_DENIED
	case core.RATE_LIMITED:
		return ERROR_CODE_RATE_LIMITED
	case core.INVALID_QUERY:
		return ERROR_CODE_INVALID_QUERY
	case core.SOURCE_UNAVAILABLE:
		return ERROR_CODE_SOURCE_UNAVAILABLE
	case core.QUERY_TIMEOUT:
		return ERROR_CODE_QUERY_TIMEOUT
	case core.RESULT_TOO_LARGE:
		return ERROR_CODE_RESULT_TOO_LARGE
	case core.QUERY_TOO_EXPENSIVE:
		return ERROR_CODE_QUERY_TOO_EXPENSIVE
	case core.SCHEMA_NOT_FOUND:
		return ERROR_CODE_SCHEMA_NOT_FOUND
	case core.POLICY_TIMEOUT:
		return ERROR_CODE_POLICY_TIMEOUT
	case core.APPROVAL_REQUIRED:
		return ERROR_CODE_APPROVAL_REQUIRED
	case core.APPROVAL_REJECTED:
		return ERROR_CODE_APPROVAL_REJECTED
	case core.APPROVAL_TIMEOUT:
		return ERROR_CODE_APPROVAL_TIMEOUT
	case core.LLM_QUERY_DENIED:
		return ERROR_CODE_LLM_QUERY_DENIED
	case core.SCHEMA_OBJECT_GONE:
		return ERROR_CODE_SCHEMA_OBJECT_GONE
	case core.STREAM_ABANDONED:
		return ERROR_CODE_STREAM_ABANDONED
	case core.STREAM_BACKPRESSURE:
		return ERROR_CODE_STREAM_BACKPRESSURE
	case core.ADAPTER_BUDGET_EXCEEDED:
		return ERROR_CODE_ADAPTER_BUDGET_EXCEEDED
	case core.SAGA_COMPENSATED:
		return ERROR_CODE_SAGA_COMPENSATED
	case core.QUARANTINED:
		return ERROR_CODE_QUARANTINED
	case core.FEATURE_DISABLED:
		return ERROR_CODE_FEATURE_DISABLED
	case core.SOURCE_NOT_FOUND:
		return ERROR_CODE_SOURCE_NOT_FOUND
	case core.CONTEXT_CANCELED:
		return ERROR_CODE_CONTEXT_CANCELED
	case core.INIT_ERROR:
		return ERROR_CODE_INIT_ERROR
	case core.SIGNATURE_REJECTED:
		return ERROR_CODE_SIGNATURE_REJECTED
	case core.PARTIAL_RESULT:
		return ERROR_CODE_PARTIAL_RESULT
	case core.TEMPLATE_NOT_FOUND:
		return ERROR_CODE_TEMPLATE_NOT_FOUND
	case core.TEMPLATE_PARAM_INVALID:
		return ERROR_CODE_TEMPLATE_PARAM_INVALID
	case core.TEMPLATE_APPROVAL_INVALID:
		return ERROR_CODE_TEMPLATE_APPROVAL_INVALID
	case core.SAGA_LIMIT_EXCEEDED:
		return ERROR_CODE_SAGA_LIMIT_EXCEEDED
	case core.SAGA_COMPENSATION_FAILED:
		return ERROR_CODE_SAGA_COMPENSATION_FAILED
	case core.SAGA_STUCK:
		return ERROR_CODE_SAGA_STUCK
	case core.SAGA_STEP_FAILED:
		return ERROR_CODE_SAGA_STEP_FAILED
	case core.SCHEMA_DRIFT_BLOCKED:
		return ERROR_CODE_SCHEMA_DRIFT_BLOCKED
	case core.SCHEMA_QUARANTINED:
		return ERROR_CODE_SCHEMA_QUARANTINED
	case core.CLASSIFIER_DISABLED:
		return ERROR_CODE_CLASSIFIER_DISABLED
	case core.CLASSIFIER_TIMEOUT:
		return ERROR_CODE_CLASSIFIER_TIMEOUT
	case core.RESIDENCY_VIOLATION:
		return ERROR_CODE_RESIDENCY_VIOLATION
	case core.QUALITY_THRESHOLD_FAILED:
		return ERROR_CODE_QUALITY_THRESHOLD_FAILED
	case core.CLEANSE_RULE_INVALID:
		return ERROR_CODE_CLEANSE_RULE_INVALID
	case core.CLEAN_JOB_HALTED:
		return ERROR_CODE_CLEAN_JOB_HALTED
	case core.CLEAN_JOB_STUCK:
		return ERROR_CODE_CLEAN_JOB_STUCK
	case core.CLEAN_CANARY_FAILED:
		return ERROR_CODE_CLEAN_CANARY_FAILED
	case core.CLEAN_RECONCILE_FAILED:
		return ERROR_CODE_CLEAN_RECONCILE_FAILED
	case core.CLEAN_ROLLBACK_FAILED:
		return ERROR_CODE_CLEAN_ROLLBACK_FAILED
	case core.INTERNAL_ERROR:
		return ERROR_CODE_INTERNAL_ERROR
	default:
		return ERROR_CODE_INTERNAL_ERROR
	}
}

func errorCodeFromWire(w ErrorCode) core.ErrorCode {
	switch w {
	case ERROR_CODE_OK:
		return core.OK
	case ERROR_CODE_PERMISSION_DENIED:
		return core.PERMISSION_DENIED
	case ERROR_CODE_RATE_LIMITED:
		return core.RATE_LIMITED
	case ERROR_CODE_INVALID_QUERY:
		return core.INVALID_QUERY
	case ERROR_CODE_SOURCE_UNAVAILABLE:
		return core.SOURCE_UNAVAILABLE
	case ERROR_CODE_QUERY_TIMEOUT:
		return core.QUERY_TIMEOUT
	case ERROR_CODE_RESULT_TOO_LARGE:
		return core.RESULT_TOO_LARGE
	case ERROR_CODE_QUERY_TOO_EXPENSIVE:
		return core.QUERY_TOO_EXPENSIVE
	case ERROR_CODE_SCHEMA_NOT_FOUND:
		return core.SCHEMA_NOT_FOUND
	case ERROR_CODE_POLICY_TIMEOUT:
		return core.POLICY_TIMEOUT
	case ERROR_CODE_APPROVAL_REQUIRED:
		return core.APPROVAL_REQUIRED
	case ERROR_CODE_APPROVAL_REJECTED:
		return core.APPROVAL_REJECTED
	case ERROR_CODE_APPROVAL_TIMEOUT:
		return core.APPROVAL_TIMEOUT
	case ERROR_CODE_LLM_QUERY_DENIED:
		return core.LLM_QUERY_DENIED
	case ERROR_CODE_SCHEMA_OBJECT_GONE:
		return core.SCHEMA_OBJECT_GONE
	case ERROR_CODE_STREAM_ABANDONED:
		return core.STREAM_ABANDONED
	case ERROR_CODE_STREAM_BACKPRESSURE:
		return core.STREAM_BACKPRESSURE
	case ERROR_CODE_ADAPTER_BUDGET_EXCEEDED:
		return core.ADAPTER_BUDGET_EXCEEDED
	case ERROR_CODE_SAGA_COMPENSATED:
		return core.SAGA_COMPENSATED
	case ERROR_CODE_QUARANTINED:
		return core.QUARANTINED
	case ERROR_CODE_FEATURE_DISABLED:
		return core.FEATURE_DISABLED
	case ERROR_CODE_SOURCE_NOT_FOUND:
		return core.SOURCE_NOT_FOUND
	case ERROR_CODE_CONTEXT_CANCELED:
		return core.CONTEXT_CANCELED
	case ERROR_CODE_INIT_ERROR:
		return core.INIT_ERROR
	case ERROR_CODE_SIGNATURE_REJECTED:
		return core.SIGNATURE_REJECTED
	case ERROR_CODE_PARTIAL_RESULT:
		return core.PARTIAL_RESULT
	case ERROR_CODE_TEMPLATE_NOT_FOUND:
		return core.TEMPLATE_NOT_FOUND
	case ERROR_CODE_TEMPLATE_PARAM_INVALID:
		return core.TEMPLATE_PARAM_INVALID
	case ERROR_CODE_TEMPLATE_APPROVAL_INVALID:
		return core.TEMPLATE_APPROVAL_INVALID
	case ERROR_CODE_SAGA_LIMIT_EXCEEDED:
		return core.SAGA_LIMIT_EXCEEDED
	case ERROR_CODE_SAGA_COMPENSATION_FAILED:
		return core.SAGA_COMPENSATION_FAILED
	case ERROR_CODE_SAGA_STUCK:
		return core.SAGA_STUCK
	case ERROR_CODE_SAGA_STEP_FAILED:
		return core.SAGA_STEP_FAILED
	case ERROR_CODE_SCHEMA_DRIFT_BLOCKED:
		return core.SCHEMA_DRIFT_BLOCKED
	case ERROR_CODE_SCHEMA_QUARANTINED:
		return core.SCHEMA_QUARANTINED
	case ERROR_CODE_CLASSIFIER_DISABLED:
		return core.CLASSIFIER_DISABLED
	case ERROR_CODE_CLASSIFIER_TIMEOUT:
		return core.CLASSIFIER_TIMEOUT
	case ERROR_CODE_RESIDENCY_VIOLATION:
		return core.RESIDENCY_VIOLATION
	case ERROR_CODE_QUALITY_THRESHOLD_FAILED:
		return core.QUALITY_THRESHOLD_FAILED
	case ERROR_CODE_CLEANSE_RULE_INVALID:
		return core.CLEANSE_RULE_INVALID
	case ERROR_CODE_CLEAN_JOB_HALTED:
		return core.CLEAN_JOB_HALTED
	case ERROR_CODE_CLEAN_JOB_STUCK:
		return core.CLEAN_JOB_STUCK
	case ERROR_CODE_CLEAN_CANARY_FAILED:
		return core.CLEAN_CANARY_FAILED
	case ERROR_CODE_CLEAN_RECONCILE_FAILED:
		return core.CLEAN_RECONCILE_FAILED
	case ERROR_CODE_CLEAN_ROLLBACK_FAILED:
		return core.CLEAN_ROLLBACK_FAILED
	case ERROR_CODE_INTERNAL_ERROR:
		return core.INTERNAL_ERROR
	default:
		return core.INTERNAL_ERROR
	}
}
