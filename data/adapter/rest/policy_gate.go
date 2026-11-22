package rest

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type gateDirectives struct {
	RedactColumns []string
	RowFilter     core.FilterDoc
}

// The result reflects the unfiltered response, so any mandated row filter or redaction refuses.
func (a *RestAdapter) runGate(ctx context.Context, verb policy.Verb, table string) *core.Error {
	directives, gateErr := a.readDirectives(ctx, verb, table)
	if gateErr != nil {
		return gateErr
	}
	mandatesRestriction := len(directives.RedactColumns) > 0 || directives.RowFilter.Root.Op != core.FilterOpUnspecified
	if mandatesRestriction {
		return core.New(core.FEATURE_DISABLED,
			"rest: policy mandates row-filter/redaction which a metadata-only read cannot apply; refusing")
	}
	return nil
}

// A non-nil error must be surfaced verbatim with no I/O. A nil gate allows with no directives.
func (a *RestAdapter) readDirectives(ctx context.Context, verb policy.Verb, table string) (gateDirectives, *core.Error) {
	if a.gate == nil {
		return gateDirectives{}, nil
	}
	op := policy.Operation{Verb: verb, Source: a.policySource, Table: table}
	res, caller := a.gate.CheckInner(ctx, op, a.policyCaller)
	if !res.Allow {
		return gateDirectives{}, res.Err
	}
	directives, resolveErr := resolveDirectives(a.policyService, caller, policy.EffectiveInnerOp(ctx, a.policyCaller, op))
	if resolveErr != nil {
		// A row_filter that fails to compile against this caller must deny, not proceed unfiltered.
		return gateDirectives{}, core.New(core.INTERNAL_ERROR, resolveErr.Error())
	}
	// The decision mandates redaction but recovery yields nothing; refuse.
	nothingResolved := len(directives.RedactColumns) == 0 && directives.RowFilter.Root.Op == core.FilterOpUnspecified
	if res.Decision.Outcome == policy.OutcomeAllowWithRedaction && nothingResolved {
		return gateDirectives{}, core.New(core.FEATURE_DISABLED,
			"rest: policy decision requires redaction/row-filter but no directives resolved; refusing")
	}
	return directives, nil
}

// resolveDirectives recovers the row_filter and column excludes Decision.Sanitise strips.
// An unrecoverable set is refused by the caller, never treated as unrestricted.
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
