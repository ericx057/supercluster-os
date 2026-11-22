package postgres

import (
	"context"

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
}

func (a *PostgresAdapter) runGate(ctx context.Context, verb policy.Verb, schema, table string, columns []string, filters map[string]string, estBytes int64, estCredits float64) (allow bool, directives gateDirectives, err *core.Error) {
	if a.gate == nil {
		return true, gateDirectives{}, nil
	}

	op := buildOp(verb, a.policySource, schema, table, columns, filters, estBytes, estCredits)
	res, caller := a.gate.CheckInner(ctx, op, a.policyCaller)
	if !res.Allow {
		return false, gateDirectives{}, res.Err
	}

	// The Gate strips directives from its Decision; recover them, and deny if a row_filter fails to compile.
	directives, resolveErr := resolveDirectives(a.policyService, caller, policy.EffectiveInnerOp(ctx, a.policyCaller, op))
	if resolveErr != nil {
		return false, gateDirectives{}, core.New(core.INTERNAL_ERROR, resolveErr.Error())
	}

	// Fail closed: redaction was mandated but none could be recovered, so rows would leave unredacted.
	noDirectivesResolved := len(directives.RedactColumns) == 0 && directives.RowFilter.Root.Op == core.FilterOpUnspecified
	if res.Decision.Outcome == policy.OutcomeAllowWithRedaction && noDirectivesResolved {
		return false, gateDirectives{}, core.New(core.FEATURE_DISABLED,
			"postgres: policy decision requires redaction/row-filter but no directives resolved; refusing")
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

func stripColumns(cols []string, remove []string) []string {
	if len(cols) == 0 || len(remove) == 0 {
		return cols
	}
	mask := make(map[string]struct{}, len(remove))
	for _, c := range remove {
		mask[c] = struct{}{}
	}
	out := make([]string, 0, len(cols))
	for _, c := range cols {
		if _, hit := mask[c]; hit {
			continue
		}
		out = append(out, c)
	}
	return out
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

// The row filter joins the FilterDoc, never the SQL text, so its values compile to placeholders.
func mergeRowFilter(q core.Query, policyFilter core.FilterDoc) core.Query {
	if policyFilter.Root.Op == core.FilterOpUnspecified {
		return q
	}
	if q.Filter.Root.Op == core.FilterOpUnspecified {
		q.Filter = policyFilter
		return q
	}
	q.Filter = core.FilterDoc{Root: core.FilterNode{
		Op:       core.FilterOpAnd,
		Children: []core.FilterNode{q.Filter.Root, policyFilter.Root},
	}}
	return q
}
