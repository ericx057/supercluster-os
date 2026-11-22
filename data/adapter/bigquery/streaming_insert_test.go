package bigquery_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type streamingDriver struct {
	lastTable   bigquery.TableRef
	lastRows    []bigquery.Row
	insertCalls int
	insertErr   error
}

func (d *streamingDriver) SubmitJob(_ context.Context, _ bigquery.SubmitRequest) (bigquery.JobHandle, error) {
	return bigquery.JobHandle{}, nil
}

func (d *streamingDriver) PollJob(_ context.Context, _ bigquery.JobHandle) (base.JobState, error) {
	return base.JobPending, nil
}

func (d *streamingDriver) CancelJob(_ context.Context, _ bigquery.JobHandle) error {
	return nil
}

func (d *streamingDriver) DryRun(_ context.Context, _ bigquery.SubmitRequest) (bigquery.DryRunResult, error) {
	return bigquery.DryRunResult{}, nil
}

func (d *streamingDriver) StreamingInsert(_ context.Context, table bigquery.TableRef, rows []bigquery.Row) error {
	d.insertCalls++
	d.lastTable = table
	d.lastRows = rows
	return d.insertErr
}

func (d *streamingDriver) FetchChunk(_ context.Context, _ bigquery.JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{}, nil
}

func (d *streamingDriver) Close() error { return nil }

var _ bigquery.Driver = (*streamingDriver)(nil)

func newGoodTable() bigquery.TableRef {
	return bigquery.TableRef{
		Project: "proj",
		Dataset: "ds",
		Table:   "tbl",
	}
}

func newGoodRows() []bigquery.Row {
	return []bigquery.Row{
		{InsertID: "id-1", Values: map[string]any{"a": 1}},
		{InsertID: "id-2", Values: map[string]any{"a": 2}},
	}
}

func TestStreamingInsertCapabilityDisabledShortCircuits(t *testing.T) {
	t.Parallel()

	drv := &streamingDriver{}
	ins, err := bigquery.NewStreamingInserterForTest(drv, false)
	if err != nil {
		t.Fatalf("NewStreamingInserterForTest: %v", err)
	}

	gotErr := ins.Insert(context.Background(), newGoodTable(), newGoodRows())
	if gotErr == nil {
		t.Fatal("Insert: want FEATURE_DISABLED, got nil")
	}
	var cerr *core.Error
	if !errors.As(gotErr, &cerr) {
		t.Fatalf("err is not *core.Error: %v", gotErr)
	}
	if cerr.Code != core.FEATURE_DISABLED {
		t.Fatalf("Code = %v, want FEATURE_DISABLED", cerr.Code)
	}
	if drv.insertCalls != 0 {
		t.Fatalf("StreamingInsert calls = %d, want 0 (driver must NOT be called)", drv.insertCalls)
	}
}

func TestStreamingInsertHappyPath(t *testing.T) {
	t.Parallel()

	drv := &streamingDriver{}
	ins, err := bigquery.NewStreamingInserterForTest(drv, true)
	if err != nil {
		t.Fatalf("NewStreamingInserterForTest: %v", err)
	}

	table := newGoodTable()
	rows := newGoodRows()
	if err := ins.Insert(context.Background(), table, rows); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if drv.insertCalls != 1 {
		t.Fatalf("StreamingInsert calls = %d, want 1", drv.insertCalls)
	}
	if drv.lastTable != table {
		t.Fatalf("StreamingInsert table = %+v, want %+v", drv.lastTable, table)
	}
	if len(drv.lastRows) != len(rows) {
		t.Fatalf("StreamingInsert rows len = %d, want %d", len(drv.lastRows), len(rows))
	}
	for i := range rows {
		if drv.lastRows[i].InsertID != rows[i].InsertID {
			t.Errorf("row[%d].InsertID = %q, want %q",
				i, drv.lastRows[i].InsertID, rows[i].InsertID)
		}
	}
}

func TestStreamingInsertEmptyRowsSkipsDriver(t *testing.T) {
	t.Parallel()

	drv := &streamingDriver{}
	ins, err := bigquery.NewStreamingInserterForTest(drv, true)
	if err != nil {
		t.Fatalf("NewStreamingInserterForTest: %v", err)
	}

	if err := ins.Insert(context.Background(), newGoodTable(), []bigquery.Row{}); err != nil {
		t.Fatalf("Insert(empty rows): want nil, got %v", err)
	}
	if drv.insertCalls != 0 {
		t.Fatalf("StreamingInsert calls = %d, want 0 (empty slice must NOT reach driver)", drv.insertCalls)
	}
}

func TestStreamingInsertNilRowsSkipsDriver(t *testing.T) {
	t.Parallel()

	drv := &streamingDriver{}
	ins, err := bigquery.NewStreamingInserterForTest(drv, true)
	if err != nil {
		t.Fatalf("NewStreamingInserterForTest: %v", err)
	}

	if err := ins.Insert(context.Background(), newGoodTable(), nil); err != nil {
		t.Fatalf("Insert(nil rows): want nil, got %v", err)
	}
	if drv.insertCalls != 0 {
		t.Fatalf("StreamingInsert calls = %d, want 0 (nil slice must NOT reach driver)", drv.insertCalls)
	}
}

func TestStreamingInsertTableValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		table     bigquery.TableRef
		wantField string
	}{
		{
			name:      "project_required",
			table:     bigquery.TableRef{Project: "", Dataset: "ds", Table: "tbl"},
			wantField: "project",
		},
		{
			name:      "dataset_required",
			table:     bigquery.TableRef{Project: "proj", Dataset: "", Table: "tbl"},
			wantField: "dataset",
		},
		{
			name:      "table_required",
			table:     bigquery.TableRef{Project: "proj", Dataset: "ds", Table: ""},
			wantField: "table",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			drv := &streamingDriver{}
			ins, err := bigquery.NewStreamingInserterForTest(drv, true)
			if err != nil {
				t.Fatalf("NewStreamingInserterForTest: %v", err)
			}

			gotErr := ins.Insert(context.Background(), tc.table, newGoodRows())
			if gotErr == nil {
				t.Fatalf("Insert(%+v): want error, got nil", tc.table)
			}
			var cerr *core.Error
			if !errors.As(gotErr, &cerr) {
				t.Fatalf("err is not *core.Error: %v", gotErr)
			}
			if cerr.Code != core.INVALID_QUERY {
				t.Fatalf("Code = %v, want INVALID_QUERY", cerr.Code)
			}
			if !strings.Contains(strings.ToLower(cerr.Message), tc.wantField) {
				t.Errorf("error message %q missing field name %q",
					cerr.Message, tc.wantField)
			}
			if drv.insertCalls != 0 {
				t.Fatalf("StreamingInsert calls = %d, want 0 (invalid table must NOT reach driver)", drv.insertCalls)
			}
		})
	}
}

func TestStreamingInsertWrapsDriverError(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	drv := &streamingDriver{insertErr: boom}
	ins, err := bigquery.NewStreamingInserterForTest(drv, true)
	if err != nil {
		t.Fatalf("NewStreamingInserterForTest: %v", err)
	}

	gotErr := ins.Insert(context.Background(), newGoodTable(), newGoodRows())
	if gotErr == nil {
		t.Fatal("Insert: want error, got nil")
	}
	var ce *core.Error
	if !errors.As(gotErr, &ce) {
		t.Fatalf("Insert: want *core.Error, got %T (%v)", gotErr, gotErr)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("error code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if !errors.Is(gotErr, boom) {
		t.Errorf("errors.Is(err, boom) = false; err = %v", gotErr)
	}
}

func TestStreamingInserterNilDriverRejected(t *testing.T) {
	t.Parallel()

	ins, err := bigquery.NewStreamingInserterForTest(nil, true)
	if err == nil {
		t.Fatalf("NewStreamingInserterForTest(nil): want error, got inserter %+v", ins)
	}
	if ins != nil {
		t.Fatalf("inserter = %+v, want nil on error", ins)
	}
}
