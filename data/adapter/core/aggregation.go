package core

import (
	"context"
	"encoding/json"
	"time"
)

type AggregationOp int

// The integer order is wire-stable; new operators must be appended.
const (
	AggregationOpUnspecified AggregationOp = iota
	AggregationOpMatch
	AggregationOpProject
	AggregationOpGroup
	AggregationOpSort
	AggregationOpLimit
	AggregationOpSkip
	AggregationOpUnwind
	AggregationOpAddFields
	AggregationOpCount
)

func (o AggregationOp) String() string {
	switch o {
	case AggregationOpMatch:
		return "match"
	case AggregationOpProject:
		return "project"
	case AggregationOpGroup:
		return "group"
	case AggregationOpSort:
		return "sort"
	case AggregationOpLimit:
		return "limit"
	case AggregationOpSkip:
		return "skip"
	case AggregationOpUnwind:
		return "unwind"
	case AggregationOpAddFields:
		return "add_fields"
	case AggregationOpCount:
		return "count"
	default:
		return "unspecified"
	}
}

func (o AggregationOp) MarshalJSON() ([]byte, error) {
	return json.Marshal(o.String())
}

// UnmarshalJSON decodes an unknown label to AggregationOpUnspecified.
func (o *AggregationOp) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	switch s {
	case "match":
		*o = AggregationOpMatch
	case "project":
		*o = AggregationOpProject
	case "group":
		*o = AggregationOpGroup
	case "sort":
		*o = AggregationOpSort
	case "limit":
		*o = AggregationOpLimit
	case "skip":
		*o = AggregationOpSkip
	case "unwind":
		*o = AggregationOpUnwind
	case "add_fields":
		*o = AggregationOpAddFields
	case "count":
		*o = AggregationOpCount
	default:
		*o = AggregationOpUnspecified
	}
	return nil
}

type AggregationStage struct {
	Op AggregationOp `json:"op"`
	// Field is the group-by, sort or unwind path; empty for $count, $limit and $skip.
	Field string `json:"field,omitempty"`
	// Direction is meaningful only for $sort.
	Direction SortDirection `json:"direction"`
	// N is meaningful only for $limit and $skip.
	N      int64                  `json:"n,omitempty"`
	Values map[string]FilterValue `json:"values,omitempty"`
	// Children is reserved for nested pipelines; unused in v1.
	Children []AggregationStage `json:"children,omitempty"`
}

type Aggregation struct {
	Source string             `json:"source"`
	Target string             `json:"target"`
	Stages []AggregationStage `json:"stages"`
	// Deadline is clamped by the dispatcher's policy.
	Deadline    time.Duration    `json:"deadline"`
	Consistency ConsistencyModel `json:"consistency"`
}

// Aggregator is separate from Adapter to keep the v1 interface frozen; detect it by type assertion.
type Aggregator interface {
	Aggregate(ctx context.Context, conn Connection, agg Aggregation) (Result, error)
}
