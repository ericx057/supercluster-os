package result

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNewProcessed_CopiesResultMeta(t *testing.T) {
	t.Parallel()

	in := core.Result{
		ResultID:        "r-1",
		AdapterID:       core.AdapterID("noop"),
		AdapterVersion:  "0.0.1",
		RowCount:        10,
		BytesRead:       100,
		ContentSHA256:   "sha256:abc",
		Cursor:          "cur",
		Truncated:       false,
		Redacted:        false,
		RedactedColumns: []string{"email"},
		Consistency:     core.ConsistencyModel(0),
	}

	p := NewProcessed(in)

	wantID := in.ResultID
	wantCols := append([]string(nil), in.RedactedColumns...)

	in.RedactedColumns[0] = "ssn"
	in.ResultID = "r-2"

	if p.Result.ResultID != wantID {
		t.Errorf("Processed.Result.ResultID = %q, want %q", p.Result.ResultID, wantID)
	}
	if len(p.Result.RedactedColumns) != len(wantCols) {
		t.Fatalf("Processed.Result.RedactedColumns len = %d, want %d", len(p.Result.RedactedColumns), len(wantCols))
	}
	if p.Result.RedactedColumns[0] != wantCols[0] {
		t.Errorf("Processed.Result.RedactedColumns[0] = %q, want %q (aliased!)", p.Result.RedactedColumns[0], wantCols[0])
	}
}

func TestProcessed_RowsAndPerRowHashes_DefaultEmpty(t *testing.T) {
	t.Parallel()

	p := NewProcessed(core.Result{ResultID: "r-1"})

	if len(p.Rows) != 0 {
		t.Errorf("Processed.Rows len = %d, want 0", len(p.Rows))
	}
	if len(p.PerRowHashes) != 0 {
		t.Errorf("Processed.PerRowHashes len = %d, want 0", len(p.PerRowHashes))
	}
	if p.Cursor != "" {
		t.Errorf("Processed.Cursor = %q, want \"\"", p.Cursor)
	}
	if p.Stats.RowsDropped != 0 || p.Stats.BytesProcessed != 0 || p.Stats.RowsScrubbed != 0 {
		t.Errorf("Processed.Stats not zero: %+v", p.Stats)
	}
	if len(p.Stats.ColumnsRedacted) != 0 {
		t.Errorf("Processed.Stats.ColumnsRedacted len = %d, want 0", len(p.Stats.ColumnsRedacted))
	}
}
