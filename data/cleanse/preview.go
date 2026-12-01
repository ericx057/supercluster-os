package cleanse

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	defaultPreviewLimit  = 1000
	maxExamplesPerColumn = 5
)

// Example is the only type holding raw cell values, set only for RedactionNone columns.
// Any boundary that forwards a PreviewResult over the network must drop Examples.
type Example struct {
	Before string `json:"before"`
	After  string `json:"after"`
}

type ColumnChange struct {
	Column         string    `json:"column"`
	Changed        int64     `json:"changed"`
	Quarantined    int64     `json:"quarantined"`
	DistinctBefore int64     `json:"distinct_before"`
	DistinctAfter  int64     `json:"distinct_after"`
	Examples       []Example `json:"examples,omitempty"`
	Redacted       bool      `json:"redacted"`
}

type PreviewResult struct {
	TenantID        string         `json:"tenant_id"`
	SourceID        string         `json:"source_id"`
	Object          string         `json:"object"`
	SampleSize      int64          `json:"sample_size"`
	Columns         []ColumnChange `json:"columns"`
	QuarantinedRows int64          `json:"quarantined_rows"`
	ProducedAt      time.Time      `json:"produced_at"`
}

// A nil RedactionFunc redacts every column.
type RedactionFunc func(column string) core.RedactionRule

type columnStats struct {
	changed, quarantined int64
	examples             []Example
	distinctBefore       map[string]bool
	distinctAfter        map[string]bool
}

func preview(ctx context.Context, tenant string, rs Ruleset, src SampleSource, refs ReferenceResolver, redact RedactionFunc, limit int, now func() time.Time) (PreviewResult, error) {
	if limit <= 0 {
		limit = defaultPreviewLimit
	}
	if redact == nil {
		redact = func(string) core.RedactionRule { return core.RedactionHash }
	}
	compiled, err := Compile(rs, refs)
	if err != nil {
		return PreviewResult{}, err
	}

	cols := rs.Columns()
	rows, err := src.Sample(ctx, rs.Target.Object, cols, limit)
	if err != nil {
		return PreviewResult{}, err
	}

	statsByColumn := map[string]*columnStats{}
	statsFor := func(col string) *columnStats {
		stats := statsByColumn[col]
		if stats == nil {
			stats = &columnStats{distinctBefore: map[string]bool{}, distinctAfter: map[string]bool{}}
			statsByColumn[col] = stats
		}
		return stats
	}

	var quarantinedRows int64
	for _, row := range rows {
		work := make(Row, len(row))
		for k, v := range row {
			work[k] = v
		}
		rowQuarantined := false
		touchedCols := map[string]bool{}
		for _, cell := range compiled.ApplyRow(row) {
			before := work[cell.Column]
			stats := statsFor(cell.Column)
			if !touchedCols[cell.Column] {
				stats.distinctBefore[row[cell.Column]] = true
				touchedCols[cell.Column] = true
			}
			switch cell.Act {
			case ActionChanged:
				stats.changed++
				work[cell.Column] = cell.Out
			case ActionQuarantine:
				stats.quarantined++
				rowQuarantined = true
			}
			canShowRawValue := redact(cell.Column) == core.RedactionNone
			if canShowRawValue && cell.Act == ActionChanged && len(stats.examples) < maxExamplesPerColumn {
				stats.examples = append(stats.examples, Example{Before: before, After: cell.Out})
			}
		}
		for col := range touchedCols {
			statsFor(col).distinctAfter[work[col]] = true
		}
		if rowQuarantined {
			quarantinedRows++
		}
	}

	var changes []ColumnChange
	for _, col := range cols {
		stats := statsByColumn[col]
		if stats == nil {
			continue
		}
		redacted := redact(col) != core.RedactionNone
		change := ColumnChange{
			Column:         col,
			Changed:        stats.changed,
			Quarantined:    stats.quarantined,
			DistinctBefore: int64(len(stats.distinctBefore)),
			DistinctAfter:  int64(len(stats.distinctAfter)),
			Redacted:       redacted,
		}
		if !redacted {
			change.Examples = stats.examples
		}
		changes = append(changes, change)
	}

	return PreviewResult{
		TenantID:        tenant,
		SourceID:        rs.Target.Source,
		Object:          rs.Target.Object,
		SampleSize:      int64(len(rows)),
		Columns:         changes,
		QuarantinedRows: quarantinedRows,
		ProducedAt:      now(),
	}, nil
}
