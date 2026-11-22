package base

import (
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type AggregationWhitelist struct {
	allowed map[core.AggregationOp]struct{}
}

// AggregationOpUnspecified is dropped so a caller cannot disable the gate by accident.
func NewAggregationWhitelist(allowed ...core.AggregationOp) *AggregationWhitelist {
	m := make(map[core.AggregationOp]struct{}, len(allowed))
	for _, op := range allowed {
		if op == core.AggregationOpUnspecified {
			continue
		}
		m[op] = struct{}{}
	}
	return &AggregationWhitelist{allowed: m}
}

func DefaultAggregationWhitelist() *AggregationWhitelist {
	return NewAggregationWhitelist(
		core.AggregationOpMatch,
		core.AggregationOpProject,
		core.AggregationOpGroup,
		core.AggregationOpSort,
		core.AggregationOpLimit,
		core.AggregationOpSkip,
		core.AggregationOpUnwind,
		core.AggregationOpAddFields,
		core.AggregationOpCount,
	)
}

// A nil receiver, and AggregationOpUnspecified, always deny.
func (w *AggregationWhitelist) Allows(op core.AggregationOp) bool {
	if w == nil || op == core.AggregationOpUnspecified {
		return false
	}
	_, ok := w.allowed[op]
	return ok
}

func (w *AggregationWhitelist) Size() int {
	if w == nil {
		return 0
	}
	return len(w.allowed)
}

// Check returns PERMISSION_DENIED naming the first violating stage; a nil whitelist denies any non-empty pipeline.
func (w *AggregationWhitelist) Check(agg core.Aggregation) error {
	if len(agg.Stages) == 0 {
		return nil
	}
	for _, st := range agg.Stages {
		if !w.Allows(st.Op) {
			return core.New(
				core.PERMISSION_DENIED,
				"aggregation_stage_blocked: "+st.Op.String(),
			)
		}
	}
	return nil
}
