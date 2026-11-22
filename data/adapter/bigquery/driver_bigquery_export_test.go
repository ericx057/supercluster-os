package bigquery

import (
	"context"
	"errors"
	"reflect"
	"time"
	"unsafe"

	bq "cloud.google.com/go/bigquery"
	"google.golang.org/api/option"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func SDKClientOptionsForTest(cfg Config) ([]option.ClientOption, error) {
	return sdkClientOptions(cfg)
}

func ConvertParametersForTest(params []core.Parameter) []bq.QueryParameter {
	return convertParameters(params)
}

func DerivedDeadlineForTest(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	return derivedDeadline(ctx, deadline)
}

func RowSizeApproxForTest(row core.Row) int64 {
	return rowSizeApprox(row)
}

type MapValueSaverForTest struct {
	inner *mapValueSaver
}

func (m *MapValueSaverForTest) Save() (map[string]bq.Value, string, error) {
	return m.inner.Save()
}

func NewMapValueSaverForTest(insertID string, values map[string]any) *MapValueSaverForTest {
	return &MapValueSaverForTest{inner: &mapValueSaver{insertID: insertID, values: values}}
}

func MapSDKStateForTest(status *bq.JobStatus, _ error) base.JobState {
	return mapSDKState(status)
}

func SDKStatePending() *bq.JobStatus { return &bq.JobStatus{State: bq.Pending} }

func SDKStateRunning() *bq.JobStatus { return &bq.JobStatus{State: bq.Running} }

func SDKStateDoneOK() *bq.JobStatus { return &bq.JobStatus{State: bq.Done} }

func SDKStateDoneErr() *bq.JobStatus {
	s := &bq.JobStatus{State: bq.Done}
	sv := reflect.ValueOf(s).Elem().FieldByName("err")
	settable := reflect.NewAt(sv.Type(), unsafe.Pointer(sv.UnsafeAddr())).Elem()
	settable.Set(reflect.ValueOf(error(errors.New("simulated terminal error"))))
	return s
}
