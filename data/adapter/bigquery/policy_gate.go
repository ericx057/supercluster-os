package bigquery

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func buildOp(verb policy.Verb, source, schema, table string, columns []string, filters map[string]string, estBytes int64, estCredits float64) policy.Operation {
	columnsCopy := append([]string(nil), columns...)
	filtersCopy := make(map[string]string, len(filters))
	for k, v := range filters {
		filtersCopy[k] = v
	}
	return policy.Operation{
		Verb:       verb,
		Source:     source,
		Schema:     schema,
		Table:      table,
		Columns:    columnsCopy,
		Filters:    filtersCopy,
		EstBytes:   estBytes,
		EstCredits: estCredits,
	}
}

type gateDirectives struct {
	RedactColumns []string
	RowFilter     core.FilterDoc
	CostCaps      *policy.CostCaps
}

func (a *BigQueryAdapter) runGate(ctx context.Context, verb policy.Verb, schema, table string, columns []string, filters map[string]string, estBytes int64, estCredits float64) (allow bool, directives gateDirectives, err *core.Error) {
	if a.gate == nil {
		return true, gateDirectives{}, nil
	}

	op := buildOp(verb, a.policySource, schema, table, columns, filters, estBytes, estCredits)
	res, caller := a.gate.CheckInner(ctx, op, a.policyCaller)
	if !res.Allow {
		return false, gateDirectives{}, res.Err
	}

	directives, resolveErr := resolveDirectives(a.policyService, caller, policy.EffectiveInnerOp(ctx, a.policyCaller, op))
	if resolveErr != nil {
		// A row_filter that fails to compile for this caller must deny, not proceed unfiltered.
		return false, gateDirectives{}, core.New(core.INTERNAL_ERROR, resolveErr.Error())
	}

	// Fail closed when a restriction was mandated but nothing was recovered:
	// the post-fetch row filter is this adapter's only row-level control.
	nothingResolved := len(directives.RedactColumns) == 0 && directives.RowFilter.Root.Op == core.FilterOpUnspecified
	if res.Decision.Outcome == policy.OutcomeAllowWithRedaction && nothingResolved {
		return false, gateDirectives{}, core.New(core.FEATURE_DISABLED,
			"bigquery: policy decision requires redaction/row-filter but no directives resolved; refusing")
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
		CostCaps:      resolved.CostCaps,
	}, nil
}

// Zero means unbounded.
func costCapFromDirectives(d gateDirectives) base.CostCap {
	if d.CostCaps == nil {
		return base.CostCap{}
	}
	return base.CostCap{BytesMax: d.CostCaps.BigQueryBytesPerDay}
}

func queryFilterKeys(q core.Query) map[string]string {
	return policy.FilterKeys(q.Filter.Root)
}

func mutationConditionKeys(m core.Mutation) map[string]string {
	return policy.FilterKeys(m.Conditions.Root)
}

func recordColumns(record map[string]core.FilterValue) []string {
	if len(record) == 0 {
		return nil
	}
	out := make([]string, 0, len(record))
	for k := range record {
		out = append(out, k)
	}
	return out
}

// The gate checks Target/Projection/Filter, but raw SQL can read any table or column.
func (a *BigQueryAdapter) refuseUngovernedSQL(q core.Query) error {
	if a.gate != nil && q.Cursor != "" {
		return core.New(core.PERMISSION_DENIED, "bigquery_raw_sql_not_governed")
	}
	return nil
}
