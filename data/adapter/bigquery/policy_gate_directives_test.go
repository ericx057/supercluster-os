package bigquery_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const bqDirCostCapAllowYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
            cost_caps:
              bigquery_bytes_per_day: 10000000
`

const bqDirCostCapDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
            cost_caps:
              bigquery_bytes_per_day: 100
`

const bqDirRedactYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
            columns:
              exclude: [pii_ssn]
`

const bqDirRowFilterYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bq_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "row['tenant_id'] == 'acme'"
`

func TestBQAdapterDirectives_Allow_PropagatesCostCap(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqDirCostCapAllowYAML)
	drv := readyDriver()
	drv.dryRunResult = bigquery.DryRunResult{BytesProcessed: 5_000_000}
	rec := newPolicyGateRecordingDriver(drv)
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
	if got := len(rec.submits()); got != 1 {
		t.Errorf("SubmitJob calls = %d, want 1 (cap was 10MB, estimate 5MB)", got)
	}
}

func TestBQAdapterDirectives_CostCap_RunnerEnforces_QueryTooExpensive(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqDirCostCapDenyYAML)
	drv := readyDriver()
	drv.dryRunResult = bigquery.DryRunResult{BytesProcessed: 1000}
	rec := newPolicyGateRecordingDriver(drv)
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("Query: expected QUERY_TOO_EXPENSIVE, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.QUERY_TOO_EXPENSIVE {
		t.Errorf("Query: code = %v, want QUERY_TOO_EXPENSIVE", ce.Code)
	}
	if got := len(rec.submits()); got != 0 {
		t.Errorf("SubmitJob calls = %d, want 0 on cost-cap deny", got)
	}
}

func bqTwoTenantChunk() base.Chunk {
	return base.Chunk{
		Columns: []string{"tenant_id", "name"},
		Rows: []core.Row{
			{Values: []any{"acme", "Alice"}},
			{Values: []any{"other", "Bob"}},
			{Values: []any{"acme", "Carol"}},
			{Values: []any{"other", "Dave"}},
		},
		Done: true,
	}
}

func TestBQAdapterDirectives_RowFilter_EnforcesPostFetch(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqDirRowFilterYAML)
	drv := readyDriver()
	drv.fetchChunk = bqTwoTenantChunk()
	rec := newPolicyGateRecordingDriver(drv)
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"tenant_id", "name"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	res, err := a.Query(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
	if res.RowCount != 2 {
		t.Errorf("RowCount = %d, want 2 (only tenant_id='acme' rows)", res.RowCount)
	}
	if got := len(rec.submits()); got != 1 {
		t.Errorf("SubmitJob calls = %d, want 1 (enforcement proceeds, it does not deny)", got)
	}
}

func TestBQAdapterDirectives_RowFilter_MissingColumn_FailsClosed(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqDirRowFilterYAML)
	drv := readyDriver()
	drv.fetchChunk = base.Chunk{
		Columns: []string{"name"},
		Rows:    []core.Row{{Values: []any{"Alice"}}, {Values: []any{"Bob"}}},
		Done:    true,
	}
	rec := newPolicyGateRecordingDriver(drv)
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"name"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("Query: expected INVALID_QUERY (row_filter column missing), got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("Query: got %v, want INVALID_QUERY", err)
	}
	if got := len(rec.submits()); got != 1 {
		t.Errorf("SubmitJob calls = %d, want 1 (deny is detected post-fetch)", got)
	}
}

func TestBQAdapterDirectives_RedactColumns_AppliedToResult(t *testing.T) {
	t.Parallel()

	svc := bqBuildService(t, bqDirRedactYAML)
	rec := newPolicyGateRecordingDriver(readyDriver())
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id", "name", "pii_ssn"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	res, err := a.Query(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
	if !res.Redacted {
		t.Errorf("Result.Redacted = false, want true")
	}
	found := false
	for _, c := range res.RedactedColumns {
		if c == "pii_ssn" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("Result.RedactedColumns = %v, want it to include pii_ssn", res.RedactedColumns)
	}
}
