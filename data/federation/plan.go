package federation

import (
	"context"
	"slices"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

// Leg's Residual predicates are applied in-plane after redaction.
type Leg struct {
	Source   string
	Query    core.Query        // narrowed (pushed predicates), Limit always bounded
	Residual []core.FilterNode // applied in-plane after redaction
	Columns  []string          // catalog columns of the target; nil when the catalog has none
	Agg      *AggregateSpec    // set on an aggregate leg; its rows never leave the plane raw
}

type Plan struct {
	Legs      []Leg
	Links     []catalog.EntityLink // resolved from FederatedQuery.Links
	Limit     int                  // merged-row cap, always bounded
	Aggregate *AggregateSpec       // set when the plan aggregates its single leg
}

// Bounds are fail-closed: a zero or negative bound denies every plan.
type Bounds struct {
	MaxSources    int
	MaxRowsPerLeg int
	MaxJoinedRows int
	// A zero or negative ParcelMaxHop or ParcelTTL denies every parcel operation.
	ParcelMaxHop int
	ParcelTTL    time.Duration

	// A2AEnabled gates the floor; when false the A2A fields are not consulted. Their
	// zero values are inert, not denying, so the boot gate must require explicit values.
	A2AEnabled bool
	// A2AOpenFloor is the tier at or above which an agent-bearer Open is
	// refused. Such data can still be USED, by spending the parcel into a
	// governed effect; it just cannot be seen.
	A2AOpenFloor core.Sensitivity
	// A2AUnannotated is the tier a known but unlabelled element resolves to.
	A2AUnannotated core.Sensitivity
	// A2AServiceAgentID is the one principal exempt from the floor, keyed on the
	// verified caller, never on parcel contents. Empty means no exemption.
	A2AServiceAgentID string
	// A2AServiceSources bounds what A2AServiceAgentID may redeem per tenant; a
	// tenant with no entry allows NO source.
	A2AServiceSources map[string][]string
	// A2AMaxRedemptions caps spends per parcel digest, per replica: the caller must
	// pass it already divided by the replica count. Zero is inert.
	A2AMaxRedemptions int
	// A2AServiceRPM is the fleet-wide per-minute ceiling on service redemptions;
	// admission divides it per replica. Combined with the token's RPM by taking the lower. Zero is inert.
	A2AServiceRPM int
	// A2AQueryFloor makes an above-floor direct agent Query return a sealed wire in
	// place of rows. Zero is inert.
	A2AQueryFloor bool
}

// DefaultBounds: MaxHop 2 because child accesses only grow; ParcelTTL 5 minutes
// because a parcel has no revocation store.
func DefaultBounds() Bounds {
	return Bounds{
		MaxSources: 8, MaxRowsPerLeg: 50000, MaxJoinedRows: 100000,
		ParcelMaxHop: 2, ParcelTTL: 5 * time.Minute,
	}
}

type Planner struct {
	cat    *catalog.UnifiedCatalog
	bounds Bounds
}

func NewPlanner(cat *catalog.UnifiedCatalog, b Bounds) *Planner {
	return &Planner{cat: cat, bounds: b}
}

// documentCollectionKind is the SchemaObject.Kind of a sampled document collection.
const documentCollectionKind = "collection"

func (p *Planner) Plan(ctx context.Context, tenant string, scope agent.Scope, q FederatedQuery) (Plan, error) {
	if p == nil || p.cat == nil {
		return Plan{}, core.New(core.SOURCE_UNAVAILABLE, "planner: nil catalog")
	}
	if p.bounds.MaxSources <= 0 || p.bounds.MaxRowsPerLeg <= 0 || p.bounds.MaxJoinedRows <= 0 {
		return Plan{}, core.New(core.INVALID_QUERY, "planner: bounds unset")
	}
	if tenant == "" {
		return Plan{}, core.New(core.INVALID_QUERY, "planner: tenant must be non-empty")
	}
	if len(q.Targets) == 0 {
		return Plan{}, core.New(core.INVALID_QUERY, "planner: no targets")
	}
	if len(q.Targets) > p.bounds.MaxSources {
		return Plan{}, core.New(core.INVALID_QUERY, "federated_fanout_exceeded")
	}
	// Scope is checked before any catalog lookup, so a source outside it is refused
	// the same way whether or not it (or the table) exists. Any miss denies the whole plan.
	for _, t := range q.Targets {
		if !scope.Allows(t.Source) {
			return Plan{}, core.New(core.PERMISSION_DENIED, "scope_violation:"+t.Source)
		}
	}

	legLimit := clampLimit(q.Limit, p.bounds.MaxRowsPerLeg)
	if q.Aggregate != nil {
		// The plan owns its spec: a caller editing its query afterwards cannot reach it.
		spec := *q.Aggregate
		spec.GroupBy, spec.Metrics = slices.Clone(spec.GroupBy), slices.Clone(spec.Metrics)
		if spec.OrderBy != nil {
			ob := *spec.OrderBy
			spec.OrderBy = &ob
		}
		q.Aggregate = &spec
		if err := q.Aggregate.Validate(); err != nil {
			return Plan{}, err
		}
		if len(q.Targets) != 1 || len(q.Links) != 0 || len(q.ResolvedLinks) != 0 || len(q.Targets[0].Fields) != 0 {
			return Plan{}, core.New(core.INVALID_QUERY, "aggregate_single_target_only")
		}
		// The aggregate reads up to the engine ceiling; a short read reports Complete false.
		legLimit = p.bounds.MaxRowsPerLeg
	}
	pl := Plan{Limit: clampLimit(q.Limit, p.bounds.MaxJoinedRows), Aggregate: q.Aggregate}
	targeted := make(map[string]bool, len(q.Targets))
	for _, t := range q.Targets {
		if q.Aggregate != nil {
			// Empty for a bare count(*), which keeps the governed default projection.
			t.Fields = q.Aggregate.Columns()
		}
		obj, err := p.cat.Object(ctx, tenant, t.Source, t.Object)
		if err != nil {
			return Plan{}, err
		}
		pushed, residual := narrow(t, obj)
		pushed.Limit = legLimit
		var cols []string
		// Document collections carry a sampled schema, so absent fields may still exist.
		if obj.Kind != documentCollectionKind {
			for _, c := range obj.Columns {
				cols = append(cols, c.Name)
			}
		}
		pl.Legs = append(pl.Legs, Leg{Source: t.Source, Query: pushed, Residual: residual, Columns: cols, Agg: q.Aggregate})
		targeted[t.Source] = true
	}

	// A query carries link names or resolved links, never both: two sources of
	// truth for one join is how they silently disagree.
	if len(q.Links) > 0 && len(q.ResolvedLinks) > 0 {
		return Plan{}, core.New(core.INVALID_QUERY, "planner: query carries both named and resolved links")
	}

	for _, ref := range q.Links {
		link, err := p.cat.Link(tenant, ref.Name)
		if err != nil {
			return Plan{}, err
		}
		// A join key referencing a source with no leg is unsatisfiable.
		if !targeted[link.LeftSource] || !targeted[link.RightSource] {
			return Plan{}, core.New(core.INVALID_QUERY, "planner: link "+link.Name+" references a source outside the plan")
		}
		pl.Links = append(pl.Links, link)
	}

	// The catalog is not consulted: re-resolving would let a catalog edit change
	// what a sealed parcel authorizes.
	for _, link := range q.ResolvedLinks {
		if !targeted[link.LeftSource] || !targeted[link.RightSource] {
			return Plan{}, core.New(core.INVALID_QUERY, "planner: link "+link.Name+" references a source outside the plan")
		}
		pl.Links = append(pl.Links, link)
	}

	return pl, nil
}

// clampLimit never returns an unbounded or zero row cap.
func clampLimit(limit, max int) int {
	if limit <= 0 || limit > max {
		return max
	}
	return limit
}
