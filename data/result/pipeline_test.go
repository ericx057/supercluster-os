package result

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func newTestPipeline(t *testing.T, perRowHash bool) *Pipeline {
	t.Helper()
	kr := NewMemoryKeyring(nil)
	if _, err := kr.Rotate("tenant-a", testKey("key-bytes-for-test")); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	return NewPipeline(
		NewColumnRedactor(kr, nil),
		NewScrubber(DefaultPatterns(), 50_000_000),
		NewRowFilter(),
		NewLimiter(LimitsConfig{MaxBytes: 1 << 30, MaxRows: 1 << 30}),
		NewHasher(perRowHash),
	)
}

func TestPipeline_Process_AppliesEveryStage(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := []Row{
		{Columns: []Column{
			{Name: "ssn", Kind: KindString, Value: Value{StringVal: "123-45-6789"}},
			{Name: "email", Kind: KindString, Value: Value{StringVal: "alice@example.com"}},
		}},
		{Columns: []Column{
			{Name: "ssn", Kind: KindString, Value: Value{StringVal: "987-65-4321"}},
			{Name: "email", Kind: KindString, Value: Value{StringVal: "bob@example.com"}},
		}},
	}
	meta := PolicyMeta{
		Tenant: "tenant-a",
		Region: "us",
		Rules:  []RedactionRule{{Column: "ssn", Action: ActionMask, MaskPattern: MaskPatternSSN}},
	}
	base := core.Result{ResultID: "r-1", AdapterID: core.AdapterID("noop"), AdapterVersion: "0.0.1"}
	pr, err := p.Process(context.Background(), rows, meta, base)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if !pr.Result.Redacted {
		t.Fatal("Result.Redacted not set")
	}
	if len(pr.Result.RedactedColumns) != 1 || pr.Result.RedactedColumns[0] != "ssn" {
		t.Fatalf("RedactedColumns = %v, want [ssn]", pr.Result.RedactedColumns)
	}
	if !strings.HasPrefix(pr.Result.ContentSHA256, "sha256:") {
		t.Fatalf("ContentSHA256 = %q, want sha256: prefix", pr.Result.ContentSHA256)
	}
	if pr.Result.ResultID != "r-1" {
		t.Fatalf("base meta not preserved: %+v", pr.Result)
	}
	for _, row := range pr.Rows {
		for _, col := range row.Columns {
			if col.Name == "ssn" && strings.Contains(col.Value.StringVal, "12345") {
				t.Fatalf("ssn value not masked: %q", col.Value.StringVal)
			}
			if col.Name == "email" && strings.Contains(col.Value.StringVal, "@example.com") {
				t.Fatalf("email not scrubbed: %q", col.Value.StringVal)
			}
		}
	}
}

func TestPipeline_Process_RowFilter_PopulatesRowsDropped(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := stringRows("k", "keep", "drop", "keep")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("keep")},
	}}
	meta := PolicyMeta{Tenant: "tenant-a", RowFilter: doc}
	pr, err := p.Process(context.Background(), rows, meta, core.Result{})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if pr.Stats.RowsDropped != 1 {
		t.Fatalf("RowsDropped = %d, want 1", pr.Stats.RowsDropped)
	}
	if len(pr.Rows) != 2 {
		t.Fatalf("Rows = %d, want 2", len(pr.Rows))
	}
}

func TestPipeline_Process_Truncation_SurfacesResultTooLarge(t *testing.T) {
	t.Parallel()
	kr := NewMemoryKeyring(nil)
	_, _ = kr.Rotate("t", testKey("k"))
	p := NewPipeline(
		NewColumnRedactor(kr, nil),
		NewScrubber(DefaultPatterns(), 50_000_000),
		NewRowFilter(),
		NewLimiter(LimitsConfig{MaxBytes: 1 << 30, MaxRows: 2}),
		NewHasher(false),
	)
	rows := stringRows("k", "a", "b", "c", "d")
	pr, err := p.Process(context.Background(), rows, PolicyMeta{Tenant: "t"}, core.Result{})
	if err == nil {
		t.Fatal("expected RESULT_TOO_LARGE")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("err = %v, want RESULT_TOO_LARGE", err)
	}
	if !pr.Result.Truncated {
		t.Fatal("Result.Truncated not set on truncation")
	}
	if pr.Cursor == "" {
		t.Fatal("Cursor empty on truncation")
	}
	if len(pr.Rows) != 2 {
		t.Fatalf("partial rows = %d, want 2", len(pr.Rows))
	}
}

func TestPipeline_Process_PerRowHashes_EmittedWhenOptedIn(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, true)
	rows := stringRows("k", "a", "b")
	pr, err := p.Process(context.Background(), rows, PolicyMeta{Tenant: "tenant-a", PerRowHash: true}, core.Result{})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(pr.PerRowHashes) != 2 {
		t.Fatalf("PerRowHashes = %d, want 2", len(pr.PerRowHashes))
	}
}

func TestPipeline_Process_DoesNotMutateInputRows(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := []Row{{Columns: []Column{
		{Name: "ssn", Kind: KindString, Value: Value{StringVal: "123-45-6789"}},
	}}}
	original := rows[0].Copy()
	meta := PolicyMeta{Tenant: "tenant-a", Rules: []RedactionRule{
		{Column: "ssn", Action: ActionHash},
	}}
	_, _ = p.Process(context.Background(), rows, meta, core.Result{})
	if rows[0].Columns[0].Value.StringVal != original.Columns[0].Value.StringVal {
		t.Fatalf("input row mutated: got %q want %q",
			rows[0].Columns[0].Value.StringVal,
			original.Columns[0].Value.StringVal)
	}
}

func TestPipeline_Process_StageErrorShortCircuits(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	meta := PolicyMeta{Tenant: "tenant-a", Rules: []RedactionRule{
		{Column: "x", Action: RedactionAction(99)},
	}}
	rows := []Row{{Columns: []Column{{Name: "x", Kind: KindString, Value: Value{StringVal: "v"}}}}}
	_, err := p.Process(context.Background(), rows, meta, core.Result{})
	if err == nil {
		t.Fatal("expected error")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
}

func TestPipeline_Process_NoRedaction_NoRedactedFlag(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := stringRows("k", "a", "b")
	pr, err := p.Process(context.Background(), rows, PolicyMeta{Tenant: "tenant-a"}, core.Result{})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if pr.Result.Redacted {
		t.Fatal("Result.Redacted set when nothing redacted")
	}
	if len(pr.Result.RedactedColumns) != 0 {
		t.Fatalf("RedactedColumns = %v, want empty", pr.Result.RedactedColumns)
	}
}

func TestPipeline_Process_EmptyInput_NoError(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	pr, err := p.Process(context.Background(), nil, PolicyMeta{Tenant: "tenant-a"}, core.Result{})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(pr.Rows) != 0 {
		t.Fatalf("Rows = %v, want empty", pr.Rows)
	}
	if !strings.HasPrefix(pr.Result.ContentSHA256, "sha256:") {
		t.Fatalf("empty pipeline ContentSHA256 = %q", pr.Result.ContentSHA256)
	}
}

func TestPipeline_PerRowStages_ExcludesLimiterAndHasher(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	got := p.PerRowStages()
	if len(got) != 3 {
		t.Fatalf("PerRowStages = %d, want 3 (redactor, scrubber, row filter)", len(got))
	}
	wantNames := []string{StageNameRedactor, StageNameScrubber, StageNameRowFilter}
	for i, st := range got {
		if st.Name() != wantNames[i] {
			t.Fatalf("PerRowStages[%d] = %q, want %q", i, st.Name(), wantNames[i])
		}
	}
}

func TestPipeline_ContextCancel_Propagates(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := p.Process(ctx, stringRows("k", "x"), PolicyMeta{Tenant: "tenant-a"}, core.Result{})
	if err == nil {
		t.Fatal("expected ctx err")
	}
}

func TestPipeline_ProcessWithout_FiltersThenHidesColumns(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	row := func(id, tenant string) Row {
		return Row{Columns: []Column{
			{Name: "id", Kind: KindString, Value: Value{StringVal: id}},
			{Name: "tenant", Kind: KindString, Value: Value{StringVal: tenant}},
		}}
	}
	rows := []Row{row("1", "a")}
	meta := PolicyMeta{
		Tenant: "tenant-a",
		Rules:  []RedactionRule{{Column: "tenant", Action: ActionMask, MaskPattern: MaskPatternGeneric}},
		RowFilter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpExists, Field: "tenant",
		}},
	}
	pr, err := p.ProcessWithout(context.Background(), rows, meta, core.Result{}, []string{"tenant"})
	if err != nil {
		t.Fatalf("ProcessWithout: %v", err)
	}
	if len(pr.Rows) != 1 || len(pr.Rows[0].Columns) != 1 || pr.Rows[0].Columns[0].Name != "id" {
		t.Fatalf("rows = %+v, want only id", pr.Rows)
	}
	if len(pr.Result.RedactedColumns) != 0 {
		t.Fatalf("RedactedColumns = %v, must not name a hidden column", pr.Result.RedactedColumns)
	}
	if len(rows[0].Columns) != 2 {
		t.Fatal("input row mutated")
	}
	want, err := p.Process(context.Background(), []Row{{Columns: rows[0].Columns[:1]}}, PolicyMeta{Tenant: "tenant-a"}, core.Result{})
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if pr.Result.ContentSHA256 != want.Result.ContentSHA256 {
		t.Fatal("hash must cover only the returned columns")
	}
}

func TestPipeline_ProcessWithout_WithheldColumnStaysRedactionEvidence(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := []Row{{Columns: []Column{
		{Name: "id", Kind: KindString, Value: Value{StringVal: "1"}},
		{Name: "tenant", Kind: KindString, Value: Value{StringVal: "a"}},
		{Name: "status", Kind: KindString, Value: Value{StringVal: "open"}},
	}}}
	pr, err := p.ProcessWithout(context.Background(), rows, PolicyMeta{Tenant: "tenant-a"}, core.Result{}, []string{"tenant", "status"}, "tenant")
	if err != nil {
		t.Fatalf("ProcessWithout: %v", err)
	}
	if got := pr.Result.RedactedColumns; len(got) != 1 || got[0] != "tenant" {
		t.Fatalf("RedactedColumns = %v, want [tenant] (policy-withheld, not the filter-only status)", got)
	}
}

func TestPipeline_ProcessWithout_CaseVariantFilterAndHiddenEvidence(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := []Row{
		{Columns: []Column{{Name: "id", Kind: KindString, Value: Value{StringVal: "1"}}, {Name: "Tenant", Kind: KindString, Value: Value{StringVal: "a"}}}},
		{Columns: []Column{{Name: "id", Kind: KindString, Value: Value{StringVal: "2"}}, {Name: "Tenant", Kind: KindString, Value: Value{StringVal: "b"}}}},
	}
	meta := PolicyMeta{
		Tenant:    "tenant-a",
		Rules:     []RedactionRule{{Column: "tenant", Action: ActionMask, MaskPattern: MaskPatternGeneric}},
		RowFilter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpExists, Field: "TENANT"}},
	}
	pr, err := p.ProcessWithout(context.Background(), rows, meta, core.Result{}, []string{"TENANT"})
	if err != nil {
		t.Fatalf("ProcessWithout: %v", err)
	}
	if len(pr.Rows) != 2 {
		t.Fatalf("rows = %d, want 2 (filter must find the Tenant column)", len(pr.Rows))
	}
	if len(pr.Result.RedactedColumns) != 0 {
		t.Fatalf("RedactedColumns = %v, must not name a hidden column", pr.Result.RedactedColumns)
	}
}

func TestPipeline_ProcessWithout_HidesEveryCaseVariant(t *testing.T) {
	t.Parallel()
	p := newTestPipeline(t, false)
	rows := []Row{{Columns: []Column{
		{Name: "id", Kind: KindString, Value: Value{StringVal: "1"}},
		{Name: "ssn", Kind: KindString, Value: Value{StringVal: "a"}},
		{Name: "SSN", Kind: KindString, Value: Value{StringVal: "b"}},
		{Name: "Café", Kind: KindString, Value: Value{StringVal: "c"}},
	}}}
	pr, err := p.ProcessWithout(context.Background(), rows, PolicyMeta{Tenant: "tenant-a"}, core.Result{}, []string{"ssn", "café"})
	if err != nil {
		t.Fatalf("ProcessWithout: %v", err)
	}
	if len(pr.Rows) != 1 || len(pr.Rows[0].Columns) != 1 || pr.Rows[0].Columns[0].Name != "id" {
		t.Fatalf("rows = %+v, want only id", pr.Rows)
	}
}
