package s3

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// gateDirectives carries the mandated output governance recovered on the ALLOW path.
type gateDirectives struct {
	RedactColumns []string
	RowFilter     core.FilterDoc
}

func (d gateDirectives) mandated() bool {
	return len(d.RedactColumns) > 0 || d.RowFilter.Root.Op != core.FilterOpUnspecified
}

// Opaque blobs and Query metadata cannot apply directives, so any mandated
// row filter or redaction refuses.
func (s *S3Adapter) runGate(ctx context.Context, verb policy.Verb, target string) *core.Error {
	d, gerr := s.readDirectives(ctx, verb, target)
	if gerr != nil {
		return gerr
	}
	if d.mandated() {
		return core.New(core.FEATURE_DISABLED,
			"s3: policy mandates row-filter/redaction which this adapter cannot enforce over object storage; refusing")
	}
	return nil
}

// Recovers the directives Decision.Sanitise strips. A non-nil error must be
// surfaced verbatim with no object I/O; a nil gate allows with no directives.
func (s *S3Adapter) readDirectives(ctx context.Context, verb policy.Verb, target string) (gateDirectives, *core.Error) {
	if s.gate == nil {
		return gateDirectives{}, nil
	}
	op := policy.Operation{Verb: verb, Source: s.policySource, Table: target}
	res, caller := s.gate.CheckInner(ctx, op, s.policyCaller)
	if !res.Allow {
		return gateDirectives{}, res.Err
	}
	directives, resolveErr := resolveDirectives(s.policyService, caller, policy.EffectiveInnerOp(ctx, s.policyCaller, op))
	if resolveErr != nil {
		// A row_filter that fails to compile against this caller must deny, not proceed unfiltered.
		return gateDirectives{}, core.New(core.INTERNAL_ERROR, resolveErr.Error())
	}
	// The decision mandates redaction but recovery yields nothing; refuse.
	if res.Decision.Outcome == policy.OutcomeAllowWithRedaction && !directives.mandated() {
		return gateDirectives{}, core.New(core.FEATURE_DISABLED,
			"s3: policy decision requires redaction/row-filter but no directives resolved; refusing")
	}
	return directives, nil
}

// Resolves against the bundle the engine decided with; an unrecoverable set is
// refused by readDirectives, never treated as unrestricted.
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
