package bigquery_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestBQGatedRawSQLRefused(t *testing.T) {
	t.Parallel()
	q := core.Query{Target: "accounts", Cursor: "SELECT * FROM payroll"}
	for name, call := range map[string]func(*bigquery.BigQueryAdapter, core.Connection) error{
		"Query": func(a *bigquery.BigQueryAdapter, c core.Connection) error {
			_, err := a.Query(context.Background(), c, q)
			return err
		},
		"Stream": func(a *bigquery.BigQueryAdapter, c core.Connection) error {
			_, err := a.Stream(context.Background(), c, q)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc := bqBuildService(t, bqDirCostCapAllowYAML)
			rec := newPolicyGateRecordingDriver(readyDriver())
			a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
			conn := bqConnectAndGet(t, a)
			var ce *core.Error
			if err := call(a, conn); !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
				t.Fatalf("err = %v, want PERMISSION_DENIED", err)
			}
			if n := len(rec.submits()); n != 0 {
				t.Errorf("SubmitJob calls = %d, want 0", n)
			}
		})
	}
}
