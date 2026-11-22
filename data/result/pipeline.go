package result

import (
	"context"
	"slices"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// The redactor runs first so no later stage, filter or byte budget can read through redaction.
type Pipeline struct {
	redactor  *ColumnRedactor
	scrubber  *Scrubber
	rowFilter *RowFilter
	limiter   *Limiter
	hasher    *Hasher
}

func NewPipeline(
	redactor *ColumnRedactor,
	scrubber *Scrubber,
	rowFilter *RowFilter,
	limiter *Limiter,
	hasher *Hasher,
) *Pipeline {
	return &Pipeline{
		redactor:  redactor,
		scrubber:  scrubber,
		rowFilter: rowFilter,
		limiter:   limiter,
		hasher:    hasher,
	}
}

// Streams use their own caps and hash on close, so the limiter and hasher are excluded.
func (p *Pipeline) PerRowStages() []Stage {
	return []Stage{p.redactor, p.scrubber, p.rowFilter}
}

// RESULT_TOO_LARGE returns with partial rows and a cursor; other errors return a zero Processed.
func (p *Pipeline) Process(ctx context.Context, rows []Row, meta PolicyMeta, base core.Result) (Processed, error) {
	return p.ProcessWithout(ctx, rows, meta, base, nil)
}

// Hidden columns are dropped right after the row filter, so a column read only to filter
// never reaches the limiter, hash or caller.
func (p *Pipeline) ProcessWithout(ctx context.Context, rows []Row, meta PolicyMeta, base core.Result, hidden []string, withheld ...string) (Processed, error) {
	if err := ctx.Err(); err != nil {
		return Processed{}, err
	}

	cur := rows
	mergedStats := StageStats{}

	for _, stage := range []Stage{p.redactor, p.scrubber, p.rowFilter} {
		out, stats, err := stage.Apply(ctx, cur, meta)
		if err != nil {
			return Processed{}, err
		}
		mergedStats = mergedStats.Merge(stats)
		cur = out
	}
	if len(hidden) > 0 {
		cur = withoutColumns(cur, hidden)
		mergedStats.ColumnsRedacted = slices.DeleteFunc(slices.Clone(mergedStats.ColumnsRedacted), func(c string) bool {
			return slices.ContainsFunc(hidden, func(h string) bool { return SameColumn(h, c) })
		})
		var present []string
		for _, w := range withheld {
			if slices.ContainsFunc(rows, func(r Row) bool {
				return slices.ContainsFunc(r.Columns, func(c Column) bool { return SameColumn(w, c.Name) })
			}) {
				present = append(present, w)
			}
		}
		mergedStats = mergedStats.Merge(StageStats{ColumnsRedacted: present})
	}

	limOut, limStats, limErr := p.limiter.Apply(ctx, cur, meta)
	mergedStats = mergedStats.Merge(limStats)
	cur = limOut

	hashOut, hashStats, hashErr := p.hasher.Apply(ctx, cur, meta)
	if hashErr != nil {
		return Processed{}, hashErr
	}
	mergedStats = mergedStats.Merge(hashStats)
	cur = hashOut

	out := buildProcessed(base, cur, mergedStats)
	if limErr != nil {
		return out, limErr
	}
	return out, nil
}

func buildProcessed(base core.Result, rows []Row, stats StageStats) Processed {
	out := NewProcessed(base)
	out.Rows = rows
	out.Stats = stats
	if len(stats.ColumnsRedacted) > 0 {
		out.Result = out.Result.WithRedaction(stats.ColumnsRedacted)
	}
	out.Result.ContentSHA256 = stats.ContentSHA256
	out.Result.Truncated = stats.Truncated
	out.Cursor = stats.Cursor
	out.PerRowHashes = stats.PerRowHashes
	return out
}

func withoutColumns(rows []Row, hidden []string) []Row {
	out := make([]Row, len(rows))
	for i, r := range rows {
		out[i] = Row{Columns: slices.DeleteFunc(slices.Clone(r.Columns), func(c Column) bool {
			return slices.ContainsFunc(hidden, func(h string) bool { return SameColumn(h, c.Name) })
		})}
	}
	return out
}
