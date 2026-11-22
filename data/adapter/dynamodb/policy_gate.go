package dynamodb

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// Row filters run over decoded items: pushing them into the key condition
// would change GetItem/Query/Scan routing.
type gateDirectives struct {
	RedactColumns []string
	RowFilter     core.FilterDoc
}

// A nil gate allows with no directives. A returned *core.Error must be
// surfaced verbatim, before any SDK I/O.
func (a *DynamoDBAdapter) runGate(ctx context.Context, verb policy.Verb, table string, columns []string, filters map[string]string) (gateDirectives, *core.Error) {
	if a.gate == nil {
		return gateDirectives{}, nil
	}
	op := policy.Operation{Verb: verb, Source: a.policySource, Table: table, Columns: append([]string(nil), columns...), Filters: filters}
	res, caller := a.gate.CheckInner(ctx, op, a.policyCaller)
	if !res.Allow {
		return gateDirectives{}, res.Err
	}
	resolved, ok, err := policy.ResolveActiveDirectives(a.gate.Service(), caller, policy.EffectiveInnerOp(ctx, a.policyCaller, op))
	if err != nil {
		// A row_filter that fails to compile against this caller must deny, not proceed unfiltered.
		return gateDirectives{}, core.New(core.INTERNAL_ERROR, err.Error())
	}
	var d gateDirectives
	if ok {
		d = gateDirectives{RedactColumns: append([]string(nil), resolved.ColumnExclude...), RowFilter: resolved.RowFilter}
	}
	// The decision mandates redaction but recovery yields nothing; refuse.
	if res.Decision.Outcome == policy.OutcomeAllowWithRedaction &&
		len(d.RedactColumns) == 0 && d.RowFilter.Root.Op == core.FilterOpUnspecified {
		return gateDirectives{}, core.New(core.FEATURE_DISABLED,
			"dynamodb: policy decision requires redaction/row-filter but no directives resolved; refusing")
	}
	return d, nil
}
