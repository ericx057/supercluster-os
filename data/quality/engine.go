package quality

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Engine struct {
	maxKeyArity int
}

type EngineOption func(*Engine)

func WithMaxKeyArity(n int) EngineOption {
	return func(e *Engine) {
		if n > 0 {
			e.maxKeyArity = n
		}
	}
}

func NewEngine(opts ...EngineOption) *Engine {
	e := &Engine{maxKeyArity: defaultMaxKeyArity}
	for _, o := range opts {
		if o != nil {
			o(e)
		}
	}
	return e
}

func (e *Engine) Profile(ctx context.Context, src Source, spec ProfileSpec, redaction map[string]core.RedactionRule) ([]MetricResult, error) {
	if src == nil {
		return nil, core.New(core.INVALID_QUERY, "quality: nil source")
	}
	if spec.Object == "" {
		return nil, core.New(core.INVALID_QUERY, "quality: empty object")
	}
	aggs, err := src.Aggregate(ctx, spec.Object, spec.Columns)
	if err != nil {
		return nil, err
	}
	thresholdsByColumn := map[string]Thresholds{}
	for _, c := range spec.Columns {
		thresholdsByColumn[c.Name] = c.Thresholds
	}

	var out []MetricResult
	for _, agg := range aggs {
		th := thresholdsByColumn[agg.Column]
		out = append(out,
			withObject(spec.Object, completeness(agg, th)),
			withObject(spec.Object, validity(agg, th)),
			withObject(spec.Object, uniqueness(agg, th)),
			withObject(spec.Object, distribution(agg, redaction[agg.Column])),
		)
	}

	if len(spec.KeyTuples) > 0 {
		groups, err := src.Group(ctx, spec.Object, spec.KeyTuples, defaultGroupCap)
		if err != nil {
			return nil, err
		}
		var exactGroups []TupleGroups
		for _, g := range groups {
			th := Thresholds{}
			if len(g.Columns) == 1 {
				th = thresholdsByColumn[g.Columns[0]]
			}
			m := withObject(spec.Object, duplicates(g, th))
			if g.Truncated {
				m.Estimated = true
			} else {
				exactGroups = append(exactGroups, g)
			}
			out = append(out, m)
		}
		arity := e.maxKeyArity
		if spec.MaxKeyArity > 0 && spec.MaxKeyArity < arity {
			arity = spec.MaxKeyArity
		}
		for _, candidate := range candidateKeys(exactGroups, arity) {
			out = append(out, withObject(spec.Object, candidate))
		}
	}

	if len(spec.Invariants) > 0 {
		violations, err := src.Invariants(ctx, spec.Object, spec.Invariants)
		if err != nil {
			return nil, err
		}
		for _, violation := range violations {
			out = append(out, withObject(spec.Object, consistency(violation)))
		}
	}

	if src.Mode() == ModeEstimate {
		for i := range out {
			out[i].Estimated = true
		}
	}

	for i := range out {
		if err := out[i].Validate(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

const defaultGroupCap = 100000

func withObject(object string, m MetricResult) MetricResult {
	m.Object = object
	return m
}
