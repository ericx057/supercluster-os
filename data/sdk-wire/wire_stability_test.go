package sdkwire_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestQueryOperationWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.Query_Operation
		want int32
	}{
		{"OPERATION_UNSPECIFIED", sdkwire.Query_OPERATION_UNSPECIFIED, 0},
		{"OPERATION_SELECT", sdkwire.Query_OPERATION_SELECT, 1},
		{"OPERATION_GET", sdkwire.Query_OPERATION_GET, 2},
		{"OPERATION_SCAN", sdkwire.Query_OPERATION_SCAN, 3},
		{"OPERATION_COUNT", sdkwire.Query_OPERATION_COUNT, 4},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("Query_%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "Query_Operation."+c.name, int32(c.got))
	}
	pairs := []struct {
		core core.Operation
		wire sdkwire.Query_Operation
	}{
		{core.OperationUnspecified, sdkwire.Query_OPERATION_UNSPECIFIED},
		{core.OperationSelect, sdkwire.Query_OPERATION_SELECT},
		{core.OperationGet, sdkwire.Query_OPERATION_GET},
		{core.OperationScan, sdkwire.Query_OPERATION_SCAN},
		{core.OperationCount, sdkwire.Query_OPERATION_COUNT},
	}
	for _, p := range pairs {
		if int32(p.wire) != int32(p.core) {
			t.Errorf("core.Operation(%d) misaligned with wire Query_Operation(%d)",
				int(p.core), int32(p.wire))
		}
	}
}

func TestMutationVerbWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.Mutation_Verb
		want int32
	}{
		{"VERB_UNSPECIFIED", sdkwire.Mutation_VERB_UNSPECIFIED, 0},
		{"VERB_INSERT", sdkwire.Mutation_VERB_INSERT, 1},
		{"VERB_UPDATE", sdkwire.Mutation_VERB_UPDATE, 2},
		{"VERB_UPSERT", sdkwire.Mutation_VERB_UPSERT, 3},
		{"VERB_DELETE", sdkwire.Mutation_VERB_DELETE, 4},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("Mutation_%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "Mutation_Verb."+c.name, int32(c.got))
	}
	pairs := []struct {
		core core.MutationVerb
		wire sdkwire.Mutation_Verb
	}{
		{core.MutationVerbUnspecified, sdkwire.Mutation_VERB_UNSPECIFIED},
		{core.MutationVerbInsert, sdkwire.Mutation_VERB_INSERT},
		{core.MutationVerbUpdate, sdkwire.Mutation_VERB_UPDATE},
		{core.MutationVerbUpsert, sdkwire.Mutation_VERB_UPSERT},
		{core.MutationVerbDelete, sdkwire.Mutation_VERB_DELETE},
	}
	for _, p := range pairs {
		if int32(p.wire) != int32(p.core) {
			t.Errorf("core.MutationVerb(%d) misaligned with wire Mutation_Verb(%d)",
				int(p.core), int32(p.wire))
		}
	}
}

func TestFilterOpWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.FilterOp
		want int32
	}{
		{"FILTER_OP_UNSPECIFIED", sdkwire.FILTER_OP_UNSPECIFIED, 0},
		{"FILTER_OP_EQ", sdkwire.FILTER_OP_EQ, 1},
		{"FILTER_OP_NE", sdkwire.FILTER_OP_NE, 2},
		{"FILTER_OP_LT", sdkwire.FILTER_OP_LT, 3},
		{"FILTER_OP_LE", sdkwire.FILTER_OP_LE, 4},
		{"FILTER_OP_GT", sdkwire.FILTER_OP_GT, 5},
		{"FILTER_OP_GE", sdkwire.FILTER_OP_GE, 6},
		{"FILTER_OP_IN", sdkwire.FILTER_OP_IN, 7},
		{"FILTER_OP_NOT_IN", sdkwire.FILTER_OP_NOT_IN, 8},
		{"FILTER_OP_AND", sdkwire.FILTER_OP_AND, 9},
		{"FILTER_OP_OR", sdkwire.FILTER_OP_OR, 10},
		{"FILTER_OP_NOT", sdkwire.FILTER_OP_NOT, 11},
		{"FILTER_OP_EXISTS", sdkwire.FILTER_OP_EXISTS, 12},
		{"FILTER_OP_REGEX", sdkwire.FILTER_OP_REGEX, 13},
		{"FILTER_OP_BETWEEN", sdkwire.FILTER_OP_BETWEEN, 14},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "FilterOp."+c.name, int32(c.got))
	}
	pairs := []struct {
		core core.FilterOp
		wire sdkwire.FilterOp
	}{
		{core.FilterOpUnspecified, sdkwire.FILTER_OP_UNSPECIFIED},
		{core.FilterOpEq, sdkwire.FILTER_OP_EQ},
		{core.FilterOpNe, sdkwire.FILTER_OP_NE},
		{core.FilterOpLt, sdkwire.FILTER_OP_LT},
		{core.FilterOpLe, sdkwire.FILTER_OP_LE},
		{core.FilterOpGt, sdkwire.FILTER_OP_GT},
		{core.FilterOpGe, sdkwire.FILTER_OP_GE},
		{core.FilterOpIn, sdkwire.FILTER_OP_IN},
		{core.FilterOpNotIn, sdkwire.FILTER_OP_NOT_IN},
		{core.FilterOpAnd, sdkwire.FILTER_OP_AND},
		{core.FilterOpOr, sdkwire.FILTER_OP_OR},
		{core.FilterOpNot, sdkwire.FILTER_OP_NOT},
		{core.FilterOpExists, sdkwire.FILTER_OP_EXISTS},
		{core.FilterOpRegex, sdkwire.FILTER_OP_REGEX},
		{core.FilterOpBetween, sdkwire.FILTER_OP_BETWEEN},
	}
	for _, p := range pairs {
		if int32(p.wire) != int32(p.core) {
			t.Errorf("core.FilterOp(%d) misaligned with wire FilterOp(%d)",
				int(p.core), int32(p.wire))
		}
	}
}

func TestFilterValueKindWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.FilterValue_Kind
		want int32
	}{
		{"KIND_UNSPECIFIED", sdkwire.FilterValue_KIND_UNSPECIFIED, 0},
		{"KIND_NULL", sdkwire.FilterValue_KIND_NULL, 1},
		{"KIND_STRING", sdkwire.FilterValue_KIND_STRING, 2},
		{"KIND_INT64", sdkwire.FilterValue_KIND_INT64, 3},
		{"KIND_FLOAT64", sdkwire.FilterValue_KIND_FLOAT64, 4},
		{"KIND_BOOL", sdkwire.FilterValue_KIND_BOOL, 5},
		{"KIND_BYTES", sdkwire.FilterValue_KIND_BYTES, 6},
		{"KIND_TIME", sdkwire.FilterValue_KIND_TIME, 7},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("FilterValue_%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "FilterValue_Kind."+c.name, int32(c.got))
	}
	pairs := []struct {
		core core.FilterKind
		wire sdkwire.FilterValue_Kind
	}{
		{core.FilterKindUnspecified, sdkwire.FilterValue_KIND_UNSPECIFIED},
		{core.FilterKindNull, sdkwire.FilterValue_KIND_NULL},
		{core.FilterKindString, sdkwire.FilterValue_KIND_STRING},
		{core.FilterKindInt64, sdkwire.FilterValue_KIND_INT64},
		{core.FilterKindFloat64, sdkwire.FilterValue_KIND_FLOAT64},
		{core.FilterKindBool, sdkwire.FilterValue_KIND_BOOL},
		{core.FilterKindBytes, sdkwire.FilterValue_KIND_BYTES},
		{core.FilterKindTime, sdkwire.FilterValue_KIND_TIME},
	}
	for _, p := range pairs {
		if int32(p.wire) != int32(p.core) {
			t.Errorf("core.FilterKind(%d) misaligned with wire FilterValue_Kind(%d)",
				int(p.core), int32(p.wire))
		}
	}
}

func TestSortClauseDirectionWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.SortClause_Direction
		want int32
	}{
		{"DIRECTION_UNSPECIFIED", sdkwire.SortClause_DIRECTION_UNSPECIFIED, 0},
		{"DIRECTION_ASC", sdkwire.SortClause_DIRECTION_ASC, 1},
		{"DIRECTION_DESC", sdkwire.SortClause_DIRECTION_DESC, 2},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("SortClause_%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "SortClause_Direction."+c.name, int32(c.got))
	}
}

func TestConsistencyModelWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.ConsistencyModel
		want int32
	}{
		{"CONSISTENCY_UNSPECIFIED", sdkwire.CONSISTENCY_UNSPECIFIED, 0},
		{"CONSISTENCY_LINEARIZABLE", sdkwire.CONSISTENCY_LINEARIZABLE, 1},
		{"CONSISTENCY_STRONG", sdkwire.CONSISTENCY_STRONG, 2},
		{"CONSISTENCY_SNAPSHOT", sdkwire.CONSISTENCY_SNAPSHOT, 3},
		{"CONSISTENCY_REPEATABLE_READ", sdkwire.CONSISTENCY_REPEATABLE_READ, 4},
		{"CONSISTENCY_READ_COMMITTED", sdkwire.CONSISTENCY_READ_COMMITTED, 5},
		{"CONSISTENCY_BOUNDED_STALENESS", sdkwire.CONSISTENCY_BOUNDED_STALENESS, 6},
		{"CONSISTENCY_READ_AFTER_WRITE", sdkwire.CONSISTENCY_READ_AFTER_WRITE, 7},
		{"CONSISTENCY_EVENTUAL", sdkwire.CONSISTENCY_EVENTUAL, 8},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "ConsistencyModel."+c.name, int32(c.got))
	}
	wireByCore := map[core.ConsistencyModel]sdkwire.ConsistencyModel{
		core.ConsistencyUnspecified:      sdkwire.CONSISTENCY_UNSPECIFIED,
		core.ConsistencyLinearizable:     sdkwire.CONSISTENCY_LINEARIZABLE,
		core.ConsistencyStrong:           sdkwire.CONSISTENCY_STRONG,
		core.ConsistencySnapshot:         sdkwire.CONSISTENCY_SNAPSHOT,
		core.ConsistencyRepeatableRead:   sdkwire.CONSISTENCY_REPEATABLE_READ,
		core.ConsistencyReadCommitted:    sdkwire.CONSISTENCY_READ_COMMITTED,
		core.ConsistencyBoundedStaleness: sdkwire.CONSISTENCY_BOUNDED_STALENESS,
		core.ConsistencyReadAfterWrite:   sdkwire.CONSISTENCY_READ_AFTER_WRITE,
		core.ConsistencyEventual:         sdkwire.CONSISTENCY_EVENTUAL,
	}
	for _, c := range core.AllConsistencyModels() {
		w, ok := wireByCore[c]
		if !ok {
			t.Errorf("core.ConsistencyModel %s (%d) has no wire mapping",
				c, int(c))
			continue
		}
		if int32(w) != int32(c) {
			t.Errorf("core.ConsistencyModel %s (%d) maps to wire %d; want same integer",
				c, int(c), int32(w))
		}
	}
}

func TestErrorCodeWireIntegers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  sdkwire.ErrorCode
		want int32
	}{
		{"ERROR_CODE_OK", sdkwire.ERROR_CODE_OK, 0},
		{"ERROR_CODE_PERMISSION_DENIED", sdkwire.ERROR_CODE_PERMISSION_DENIED, 1},
		{"ERROR_CODE_RATE_LIMITED", sdkwire.ERROR_CODE_RATE_LIMITED, 2},
		{"ERROR_CODE_INVALID_QUERY", sdkwire.ERROR_CODE_INVALID_QUERY, 3},
		{"ERROR_CODE_SOURCE_UNAVAILABLE", sdkwire.ERROR_CODE_SOURCE_UNAVAILABLE, 4},
		{"ERROR_CODE_QUERY_TIMEOUT", sdkwire.ERROR_CODE_QUERY_TIMEOUT, 5},
		{"ERROR_CODE_RESULT_TOO_LARGE", sdkwire.ERROR_CODE_RESULT_TOO_LARGE, 6},
		{"ERROR_CODE_QUERY_TOO_EXPENSIVE", sdkwire.ERROR_CODE_QUERY_TOO_EXPENSIVE, 7},
		{"ERROR_CODE_SCHEMA_NOT_FOUND", sdkwire.ERROR_CODE_SCHEMA_NOT_FOUND, 8},
		{"ERROR_CODE_POLICY_TIMEOUT", sdkwire.ERROR_CODE_POLICY_TIMEOUT, 9},
		{"ERROR_CODE_APPROVAL_REQUIRED", sdkwire.ERROR_CODE_APPROVAL_REQUIRED, 10},
		{"ERROR_CODE_APPROVAL_REJECTED", sdkwire.ERROR_CODE_APPROVAL_REJECTED, 11},
		{"ERROR_CODE_APPROVAL_TIMEOUT", sdkwire.ERROR_CODE_APPROVAL_TIMEOUT, 12},
		{"ERROR_CODE_LLM_QUERY_DENIED", sdkwire.ERROR_CODE_LLM_QUERY_DENIED, 13},
		{"ERROR_CODE_SCHEMA_OBJECT_GONE", sdkwire.ERROR_CODE_SCHEMA_OBJECT_GONE, 14},
		{"ERROR_CODE_STREAM_ABANDONED", sdkwire.ERROR_CODE_STREAM_ABANDONED, 15},
		{"ERROR_CODE_STREAM_BACKPRESSURE", sdkwire.ERROR_CODE_STREAM_BACKPRESSURE, 16},
		{"ERROR_CODE_ADAPTER_BUDGET_EXCEEDED", sdkwire.ERROR_CODE_ADAPTER_BUDGET_EXCEEDED, 17},
		{"ERROR_CODE_SAGA_COMPENSATED", sdkwire.ERROR_CODE_SAGA_COMPENSATED, 18},
		{"ERROR_CODE_QUARANTINED", sdkwire.ERROR_CODE_QUARANTINED, 19},
		{"ERROR_CODE_FEATURE_DISABLED", sdkwire.ERROR_CODE_FEATURE_DISABLED, 20},
		{"ERROR_CODE_INTERNAL_ERROR", sdkwire.ERROR_CODE_INTERNAL_ERROR, 99},
	}
	for _, c := range cases {
		if int32(c.got) != c.want {
			t.Errorf("%s = %d; want %d", c.name, int32(c.got), c.want)
		}
		assertNotInReservedRange(t, "ErrorCode."+c.name, int32(c.got))
	}

	if int32(sdkwire.ERROR_CODE_INTERNAL_ERROR) != 99 {
		t.Errorf("ERROR_CODE_INTERNAL_ERROR = %d; want exactly 99",
			int32(sdkwire.ERROR_CODE_INTERNAL_ERROR))
	}
	if int32(sdkwire.ERROR_CODE_INTERNAL_ERROR) == 21 {
		t.Errorf("ERROR_CODE_INTERNAL_ERROR was sequenced to 21; must remain 99 for wire stability")
	}

	wireByCore := map[core.ErrorCode]sdkwire.ErrorCode{
		core.OK:                        sdkwire.ERROR_CODE_OK,
		core.PERMISSION_DENIED:         sdkwire.ERROR_CODE_PERMISSION_DENIED,
		core.RATE_LIMITED:              sdkwire.ERROR_CODE_RATE_LIMITED,
		core.INVALID_QUERY:             sdkwire.ERROR_CODE_INVALID_QUERY,
		core.SOURCE_UNAVAILABLE:        sdkwire.ERROR_CODE_SOURCE_UNAVAILABLE,
		core.QUERY_TIMEOUT:             sdkwire.ERROR_CODE_QUERY_TIMEOUT,
		core.RESULT_TOO_LARGE:          sdkwire.ERROR_CODE_RESULT_TOO_LARGE,
		core.QUERY_TOO_EXPENSIVE:       sdkwire.ERROR_CODE_QUERY_TOO_EXPENSIVE,
		core.SCHEMA_NOT_FOUND:          sdkwire.ERROR_CODE_SCHEMA_NOT_FOUND,
		core.POLICY_TIMEOUT:            sdkwire.ERROR_CODE_POLICY_TIMEOUT,
		core.APPROVAL_REQUIRED:         sdkwire.ERROR_CODE_APPROVAL_REQUIRED,
		core.APPROVAL_REJECTED:         sdkwire.ERROR_CODE_APPROVAL_REJECTED,
		core.APPROVAL_TIMEOUT:          sdkwire.ERROR_CODE_APPROVAL_TIMEOUT,
		core.LLM_QUERY_DENIED:          sdkwire.ERROR_CODE_LLM_QUERY_DENIED,
		core.SCHEMA_OBJECT_GONE:        sdkwire.ERROR_CODE_SCHEMA_OBJECT_GONE,
		core.STREAM_ABANDONED:          sdkwire.ERROR_CODE_STREAM_ABANDONED,
		core.STREAM_BACKPRESSURE:       sdkwire.ERROR_CODE_STREAM_BACKPRESSURE,
		core.ADAPTER_BUDGET_EXCEEDED:   sdkwire.ERROR_CODE_ADAPTER_BUDGET_EXCEEDED,
		core.SAGA_COMPENSATED:          sdkwire.ERROR_CODE_SAGA_COMPENSATED,
		core.QUARANTINED:               sdkwire.ERROR_CODE_QUARANTINED,
		core.FEATURE_DISABLED:          sdkwire.ERROR_CODE_FEATURE_DISABLED,
		core.SOURCE_NOT_FOUND:          sdkwire.ERROR_CODE_SOURCE_NOT_FOUND,
		core.CONTEXT_CANCELED:          sdkwire.ERROR_CODE_CONTEXT_CANCELED,
		core.INIT_ERROR:                sdkwire.ERROR_CODE_INIT_ERROR,
		core.SIGNATURE_REJECTED:        sdkwire.ERROR_CODE_SIGNATURE_REJECTED,
		core.PARTIAL_RESULT:            sdkwire.ERROR_CODE_PARTIAL_RESULT,
		core.TEMPLATE_NOT_FOUND:        sdkwire.ERROR_CODE_TEMPLATE_NOT_FOUND,
		core.TEMPLATE_PARAM_INVALID:    sdkwire.ERROR_CODE_TEMPLATE_PARAM_INVALID,
		core.TEMPLATE_APPROVAL_INVALID: sdkwire.ERROR_CODE_TEMPLATE_APPROVAL_INVALID,
		core.SAGA_LIMIT_EXCEEDED:       sdkwire.ERROR_CODE_SAGA_LIMIT_EXCEEDED,
		core.SAGA_COMPENSATION_FAILED:  sdkwire.ERROR_CODE_SAGA_COMPENSATION_FAILED,
		core.SAGA_STUCK:                sdkwire.ERROR_CODE_SAGA_STUCK,
		core.SAGA_STEP_FAILED:          sdkwire.ERROR_CODE_SAGA_STEP_FAILED,
		core.SCHEMA_DRIFT_BLOCKED:      sdkwire.ERROR_CODE_SCHEMA_DRIFT_BLOCKED,
		core.SCHEMA_QUARANTINED:        sdkwire.ERROR_CODE_SCHEMA_QUARANTINED,
		core.CLASSIFIER_DISABLED:       sdkwire.ERROR_CODE_CLASSIFIER_DISABLED,
		core.CLASSIFIER_TIMEOUT:        sdkwire.ERROR_CODE_CLASSIFIER_TIMEOUT,
		core.RESIDENCY_VIOLATION:       sdkwire.ERROR_CODE_RESIDENCY_VIOLATION,
		core.QUALITY_THRESHOLD_FAILED:  sdkwire.ERROR_CODE_QUALITY_THRESHOLD_FAILED,
		core.CLEANSE_RULE_INVALID:      sdkwire.ERROR_CODE_CLEANSE_RULE_INVALID,
		core.CLEAN_JOB_HALTED:          sdkwire.ERROR_CODE_CLEAN_JOB_HALTED,
		core.CLEAN_JOB_STUCK:           sdkwire.ERROR_CODE_CLEAN_JOB_STUCK,
		core.CLEAN_CANARY_FAILED:       sdkwire.ERROR_CODE_CLEAN_CANARY_FAILED,
		core.CLEAN_RECONCILE_FAILED:    sdkwire.ERROR_CODE_CLEAN_RECONCILE_FAILED,
		core.CLEAN_ROLLBACK_FAILED:     sdkwire.ERROR_CODE_CLEAN_ROLLBACK_FAILED,
		core.INTERNAL_ERROR:            sdkwire.ERROR_CODE_INTERNAL_ERROR,
	}
	for _, c := range core.AllErrorCodes() {
		w, ok := wireByCore[c]
		if !ok {
			t.Errorf("core.ErrorCode %s (%d) has no wire mapping", c, int(c))
			continue
		}
		if int32(w) != int32(c) {
			t.Errorf("core.ErrorCode %s (%d) maps to wire %d; want same integer",
				c, int(c), int32(w))
		}
	}
}

func assertNotInReservedRange(t *testing.T, name string, value int32) {
	t.Helper()
	if value >= 100 && value <= 199 {
		t.Errorf("%s = %d falls inside the reserved 100-199 range", name, value)
	}
}

func TestDataPlaneServiceWireShape(t *testing.T) {
	var _ sdkwire.DataPlaneServer = (*stubDataPlane)(nil)
	if (&sdkwire.CleanJobStatusResponse{}).ProtoReflect().Descriptor().Fields().Len() < 12 {
		t.Fatal("CleanJobStatusResponse must carry the content-disciplined status fields")
	}

	fqrFields := fieldNameSet((&sdkwire.FederatedQueryResponse{}).ProtoReflect().Descriptor().Fields())
	for _, want := range []string{"records", "row_count", "sources", "lineage_id", "content_sha"} {
		if !fqrFields[want] {
			t.Errorf("FederatedQueryResponse missing content-disciplined field %q", want)
		}
	}
	frFields := fieldNameSet((&sdkwire.FederatedRecordMsg{}).ProtoReflect().Descriptor().Fields())
	if len(frFields) != 1 || !frFields["fields"] {
		t.Errorf("FederatedRecordMsg must expose only a `fields` map, got %v", frFields)
	}
	if (&sdkwire.CatalogResponse{}).ProtoReflect().Descriptor().Fields().ByName("sources") == nil {
		t.Error("CatalogResponse must carry sources")
	}
}

func fieldNameSet(fs protoreflect.FieldDescriptors) map[string]bool {
	out := make(map[string]bool, fs.Len())
	for i := 0; i < fs.Len(); i++ {
		out[string(fs.Get(i).Name())] = true
	}
	return out
}

type stubDataPlane struct {
	sdkwire.UnimplementedDataPlaneServer
}
