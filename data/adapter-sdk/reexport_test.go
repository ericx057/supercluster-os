package sdk_test

import (
	"fmt"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"

	sdk "github.com/ericx057/supercluster-dataplane/data/adapter-sdk"
)

var sdkCodeByName = map[string]sdk.ErrorCode{
	"OK":                        sdk.OK,
	"PERMISSION_DENIED":         sdk.PERMISSION_DENIED,
	"RATE_LIMITED":              sdk.RATE_LIMITED,
	"INVALID_QUERY":             sdk.INVALID_QUERY,
	"SOURCE_UNAVAILABLE":        sdk.SOURCE_UNAVAILABLE,
	"QUERY_TIMEOUT":             sdk.QUERY_TIMEOUT,
	"RESULT_TOO_LARGE":          sdk.RESULT_TOO_LARGE,
	"QUERY_TOO_EXPENSIVE":       sdk.QUERY_TOO_EXPENSIVE,
	"SCHEMA_NOT_FOUND":          sdk.SCHEMA_NOT_FOUND,
	"POLICY_TIMEOUT":            sdk.POLICY_TIMEOUT,
	"APPROVAL_REQUIRED":         sdk.APPROVAL_REQUIRED,
	"APPROVAL_REJECTED":         sdk.APPROVAL_REJECTED,
	"APPROVAL_TIMEOUT":          sdk.APPROVAL_TIMEOUT,
	"LLM_QUERY_DENIED":          sdk.LLM_QUERY_DENIED,
	"SCHEMA_OBJECT_GONE":        sdk.SCHEMA_OBJECT_GONE,
	"STREAM_ABANDONED":          sdk.STREAM_ABANDONED,
	"STREAM_BACKPRESSURE":       sdk.STREAM_BACKPRESSURE,
	"ADAPTER_BUDGET_EXCEEDED":   sdk.ADAPTER_BUDGET_EXCEEDED,
	"SAGA_COMPENSATED":          sdk.SAGA_COMPENSATED,
	"QUARANTINED":               sdk.QUARANTINED,
	"FEATURE_DISABLED":          sdk.FEATURE_DISABLED,
	"SOURCE_NOT_FOUND":          sdk.SOURCE_NOT_FOUND,
	"CONTEXT_CANCELED":          sdk.CONTEXT_CANCELED,
	"INIT_ERROR":                sdk.INIT_ERROR,
	"SIGNATURE_REJECTED":        sdk.SIGNATURE_REJECTED,
	"PARTIAL_RESULT":            sdk.PARTIAL_RESULT,
	"INTERNAL_ERROR":            sdk.INTERNAL_ERROR,
	"TEMPLATE_NOT_FOUND":        sdk.TEMPLATE_NOT_FOUND,
	"TEMPLATE_PARAM_INVALID":    sdk.TEMPLATE_PARAM_INVALID,
	"TEMPLATE_APPROVAL_INVALID": sdk.TEMPLATE_APPROVAL_INVALID,
	"SAGA_LIMIT_EXCEEDED":       sdk.SAGA_LIMIT_EXCEEDED,
	"SAGA_COMPENSATION_FAILED":  sdk.SAGA_COMPENSATION_FAILED,
	"SAGA_STUCK":                sdk.SAGA_STUCK,
	"SAGA_STEP_FAILED":          sdk.SAGA_STEP_FAILED,
	"SCHEMA_DRIFT_BLOCKED":      sdk.SCHEMA_DRIFT_BLOCKED,
	"SCHEMA_QUARANTINED":        sdk.SCHEMA_QUARANTINED,
	"CLASSIFIER_DISABLED":       sdk.CLASSIFIER_DISABLED,
	"CLASSIFIER_TIMEOUT":        sdk.CLASSIFIER_TIMEOUT,
	"RESIDENCY_VIOLATION":       sdk.RESIDENCY_VIOLATION,
	"QUALITY_THRESHOLD_FAILED":  sdk.QUALITY_THRESHOLD_FAILED,
	"CLEANSE_RULE_INVALID":      sdk.CLEANSE_RULE_INVALID,
	"CLEAN_JOB_HALTED":          sdk.CLEAN_JOB_HALTED,
	"CLEAN_JOB_STUCK":           sdk.CLEAN_JOB_STUCK,
	"CLEAN_CANARY_FAILED":       sdk.CLEAN_CANARY_FAILED,
	"CLEAN_RECONCILE_FAILED":    sdk.CLEAN_RECONCILE_FAILED,
	"CLEAN_ROLLBACK_FAILED":     sdk.CLEAN_ROLLBACK_FAILED,
}

func TestAllCoreCodesReExported(t *testing.T) {
	for _, code := range core.AllErrorCodes() {
		name := fmt.Sprintf("%v", code) // uses ErrorCode.String()
		sdkVal, ok := sdkCodeByName[name]
		if !ok {
			t.Errorf("core.%s (wire=%d) is not re-exported by the SDK", name, int(code))
			continue
		}
		if sdk.ErrorCode(code) != sdkVal {
			t.Errorf("sdk.%s = %d; core.%s = %d: wire values diverge",
				name, int(sdkVal), name, int(code))
		}
	}

	coreSet := make(map[string]core.ErrorCode)
	for _, code := range core.AllErrorCodes() {
		coreSet[fmt.Sprintf("%v", code)] = code
	}
	for name := range sdkCodeByName {
		if _, exists := coreSet[name]; !exists {
			t.Errorf("sdk exports %s but core does not define it", name)
		}
	}
}
