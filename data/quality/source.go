package quality

import "context"

type ProfileMode int

const (
	ModeUnspecified ProfileMode = iota
	ModePushdown
	ModeScan
	ModeEstimate
)

func (m ProfileMode) String() string {
	switch m {
	case ModePushdown:
		return "pushdown"
	case ModeScan:
		return "scan"
	case ModeEstimate:
		return "estimate"
	default:
		return "unspecified"
	}
}

type ColumnAgg struct {
	Column       string
	TotalRows    int64
	NullCount    int64
	EmptyCount   int64
	Distinct     int64
	InvalidCount int64
	HasNumeric   bool
	Min          float64
	Max          float64
	Quantiles    [3]float64
	OutlierCount int64
	Estimated    bool
	SampleSize   int64
}

type TupleGroups struct {
	Columns         []string
	TotalRows       int64
	DistinctTuples  int64
	DuplicateGroups int64
	DuplicateRows   int64
	Truncated       bool
	Estimated       bool
	SampleSize      int64
}

type InvariantViolation struct {
	Invariant  string
	Violations int64
	TotalRows  int64
	Estimated  bool
	SampleSize int64
}

type Source interface {
	Mode() ProfileMode
	Aggregate(ctx context.Context, object string, specs []ColumnSpec) ([]ColumnAgg, error)
	Group(ctx context.Context, object string, tuples [][]string, max int) ([]TupleGroups, error)
	Invariants(ctx context.Context, object string, invariants []string) ([]InvariantViolation, error)
}
