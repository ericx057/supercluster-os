package result

import "context"

// Implementations must be goroutine-safe and must not mutate in; use Row.Copy.
type Stage interface {
	Apply(ctx context.Context, in []Row, meta PolicyMeta) ([]Row, StageStats, error)
	Name() string
}

const (
	StageNameRedactor  = "redactor"
	StageNameScrubber  = "scrubber"
	StageNameRowFilter = "row_filter"
	StageNameLimiter   = "limiter"
	StageNameHasher    = "hasher"
)
