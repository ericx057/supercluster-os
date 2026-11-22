package sdk_test

import (
	"reflect"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"

	sdk "github.com/ericx057/supercluster-dataplane/data/adapter-sdk"
)

func TestAdapterAlias(t *testing.T) {
	var _ core.Adapter = (sdk.Adapter)(nil)
	var _ sdk.Adapter = (core.Adapter)(nil)
}

func TestCanonicalTypeAliases(t *testing.T) {
	var _ core.Query = sdk.Query{}
	var _ sdk.Query = core.Query{}

	var _ core.Mutation = sdk.Mutation{}
	var _ sdk.Mutation = core.Mutation{}

	var _ core.Result = sdk.Result{}
	var _ sdk.Result = core.Result{}

	var _ core.Schema = sdk.Schema{}
	var _ sdk.Schema = core.Schema{}

	var _ core.Capabilities = sdk.Capabilities{}
	var _ sdk.Capabilities = core.Capabilities{}

	var _ core.Health = sdk.Health{}
	var _ sdk.Health = core.Health{}

	var _ core.ConnectionConfig = sdk.ConnectionConfig{}
	var _ sdk.ConnectionConfig = core.ConnectionConfig{}

	var _ core.FilterDoc = sdk.FilterDoc{}
	var _ sdk.FilterDoc = core.FilterDoc{}

	var _ core.FilterValue = sdk.FilterValue{}
	var _ sdk.FilterValue = core.FilterValue{}

	var _ core.SortClause = sdk.SortClause{}
	var _ sdk.SortClause = core.SortClause{}

	var _ core.Connection = (sdk.Connection)(nil)
	var _ sdk.Connection = (core.Connection)(nil)

	var _ core.ErrorCode = sdk.ErrorCode(0)
	var _ sdk.ErrorCode = core.ErrorCode(0)

	var _ *core.Error = (*sdk.Error)(nil)
	var _ *sdk.Error = (*core.Error)(nil)

	var _ core.ConsistencyModel = sdk.ConsistencyModel(0)
	var _ sdk.ConsistencyModel = core.ConsistencyModel(0)

	var _ core.AdapterID = sdk.AdapterID("")
	var _ sdk.AdapterID = core.AdapterID("")
}

func TestErrorCodeConstants(t *testing.T) {
	cases := []struct {
		name string
		got  sdk.ErrorCode
		want core.ErrorCode
	}{
		{"OK", sdk.OK, core.OK},
		{"INTERNAL_ERROR", sdk.INTERNAL_ERROR, core.INTERNAL_ERROR},
		{"QUERY_TIMEOUT", sdk.QUERY_TIMEOUT, core.QUERY_TIMEOUT},
		{"PERMISSION_DENIED", sdk.PERMISSION_DENIED, core.PERMISSION_DENIED},
		{"SOURCE_NOT_FOUND", sdk.SOURCE_NOT_FOUND, core.SOURCE_NOT_FOUND},
		{"SOURCE_UNAVAILABLE", sdk.SOURCE_UNAVAILABLE, core.SOURCE_UNAVAILABLE},
		{"FEATURE_DISABLED", sdk.FEATURE_DISABLED, core.FEATURE_DISABLED},
		{"ADAPTER_BUDGET_EXCEEDED", sdk.ADAPTER_BUDGET_EXCEEDED, core.ADAPTER_BUDGET_EXCEEDED},
		{"RATE_LIMITED", sdk.RATE_LIMITED, core.RATE_LIMITED},
		{"CONTEXT_CANCELED", sdk.CONTEXT_CANCELED, core.CONTEXT_CANCELED},
		{"INIT_ERROR", sdk.INIT_ERROR, core.INIT_ERROR},
		{"SIGNATURE_REJECTED", sdk.SIGNATURE_REJECTED, core.SIGNATURE_REJECTED},
		{"PARTIAL_RESULT", sdk.PARTIAL_RESULT, core.PARTIAL_RESULT},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if !reflect.DeepEqual(tc.got, core.ErrorCode(tc.want)) {
				t.Errorf("sdk.%s = %d; want %d", tc.name, tc.got, tc.want)
			}
		})
	}
}

func TestWrapAndNewDelegateToCore(t *testing.T) {
	var _ func(core.ErrorCode, error, ...core.Field) *core.Error = sdk.Wrap

	got := sdk.Wrap(core.INTERNAL_ERROR, nil)
	if got == nil {
		t.Fatal("sdk.Wrap returned nil")
	}
	if got.Code != core.INTERNAL_ERROR {
		t.Errorf("sdk.Wrap code = %v; want INTERNAL_ERROR", got.Code)
	}

	var _ func(core.ErrorCode, string) *core.Error = sdk.New

	gotNew := sdk.New(core.PERMISSION_DENIED, "test_msg")
	wantNew := core.New(core.PERMISSION_DENIED, "test_msg")
	if gotNew.Code != wantNew.Code || gotNew.Message != wantNew.Message {
		t.Errorf("sdk.New diverges from core.New: got %+v, want %+v", gotNew, wantNew)
	}
}
