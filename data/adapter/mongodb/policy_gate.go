package mongodb

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type gateDirectives struct {
	RedactColumns []string
	RowFilter     core.FilterDoc
}

func (d gateDirectives) mandatesFiltering() bool {
	return d.RowFilter.Root.Op != core.FilterOpUnspecified || len(d.RedactColumns) > 0
}

func (a *MongoDBAdapter) runGate(ctx context.Context, verb policy.Verb, table string, columns []string, filters map[string]string) (allow bool, directives gateDirectives, err *core.Error) {
	if a.gate == nil {
		return true, gateDirectives{}, nil
	}

	op := policy.Operation{Verb: verb, Source: a.policySource, Table: table, Columns: append([]string(nil), columns...), Filters: filters}
	res, caller := a.gate.CheckInner(ctx, op, a.policyCaller)
	if !res.Allow {
		return false, gateDirectives{}, res.Err
	}

	directives, resolveErr := resolveDirectives(a.policyService, caller, policy.EffectiveInnerOp(ctx, a.policyCaller, op))
	if resolveErr != nil {
		return false, gateDirectives{}, core.New(core.INTERNAL_ERROR, resolveErr.Error())
	}

	// Fail closed: redaction was mandated but none could be recovered.
	if res.Decision.Outcome == policy.OutcomeAllowWithRedaction && !directives.mandatesFiltering() {
		return false, gateDirectives{}, core.New(core.FEATURE_DISABLED,
			"mongodb: policy decision requires redaction/row-filter but no directives resolved; refusing")
	}

	return true, directives, nil
}

func resolveDirectives(svc *policy.Service, caller policy.Caller, op policy.Operation) (gateDirectives, error) {
	resolved, ok, err := policy.ResolveActiveDirectives(svc, caller, op)
	if err != nil || !ok {
		return gateDirectives{}, err
	}
	return gateDirectives{
		RedactColumns: append([]string(nil), resolved.ColumnExclude...),
		RowFilter:     resolved.RowFilter,
	}, nil
}
