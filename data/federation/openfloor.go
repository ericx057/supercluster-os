package federation

import (
	"context"
	"errors"
	"slices"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

// checkOpenFloor refuses an Open touching data at or above the floor unless the
// caller is the service identity. Its refusal names no source, table, column or tier.
func (f *Federator) checkOpenFloor(ctx context.Context, p agent.Principal, pc parcel.Parcel) error {
	if f == nil || !f.bounds.A2AEnabled {
		return nil
	}
	if f.isServiceIdentity(p) {
		return nil
	}
	above, err := f.aboveFloor(ctx, p.Tenant, pc.Accesses, pc.Links)
	if err != nil || above {
		return core.New(core.PERMISSION_DENIED, parcelFloorMessage)
	}
	return nil
}

// errFloorUnclassifiable is the only error aboveFloor returns. Never forwarded
// to a caller: the underlying catalog error names sources.
var errFloorUnclassifiable = errors.New("federation: floor cannot be evaluated")

// aboveFloor reports whether anything a grant touches, including its join keys,
// classifies at or above the configured floor. An error means the grant could
// not be classified, which every caller turns into a refusal.
func (f *Federator) aboveFloor(ctx context.Context, tenant string, accesses parcel.AccessSet, links []parcel.Link) (bool, error) {
	if f.cat == nil {
		return false, errFloorUnclassifiable
	}
	unified, err := f.cat.Unified(ctx, tenant)
	if err != nil {
		return false, errFloorUnclassifiable
	}

	for _, a := range accesses {
		src, ok := sourceSchemaOf(unified, a.Source)
		if !ok {
			return true, nil
		}
		if f.atOrAboveFloor(src, a) {
			return true, nil
		}
	}

	// Join keys are never returned, but joining on them leaks set membership.
	for _, l := range links {
		for _, side := range [2]struct{ source, field string }{
			{l.LeftSource, l.LeftField},
			{l.RightSource, l.RightField},
		} {
			// A side no access carries, or no table of it carries, is unclassifiable.
			classified := false
			for _, a := range accesses {
				if a.Source != side.source {
					continue
				}
				src, ok := sourceSchemaOf(unified, a.Source)
				if !ok {
					return true, nil
				}
				// Probe only where the join lands, not every table of the source.
				if !tableCarriesField(src, a, side.field) {
					continue
				}
				classified = true
				probe := parcel.Access{Source: a.Source, Table: a.Table, Columns: []string{side.field}}
				if f.atOrAboveFloor(src, probe) {
					return true, nil
				}
			}
			if !classified {
				return true, nil
			}
		}
	}
	return false, nil
}

func (f *Federator) atOrAboveFloor(src catalog.SourceSchema, a parcel.Access) bool {
	return AccessSensitivity(src, a, f.bounds.A2AUnannotated).AtLeast(f.bounds.A2AOpenFloor)
}

// queryFloorApplies reports whether a direct read should return a sealed wire
// in place of rows. Applies to agents only. An error is a refusal the caller
// returns as-is.
func (f *Federator) queryFloorApplies(ctx context.Context, p agent.Principal, q FederatedQuery) (bool, error) {
	if f == nil || !f.bounds.A2AEnabled || !f.bounds.A2AQueryFloor {
		return false, nil
	}
	if !p.IsAgent() {
		return false, nil
	}
	links, ok, err := f.resolveQueryLinks(p.Tenant, q)
	if err != nil {
		return false, core.New(core.PERMISSION_DENIED, parcelFloorMessage)
	}
	if !ok {
		// An unresolvable link name is the planner's refusal to make, not this one's.
		return false, nil
	}
	above, err := f.aboveFloor(ctx, p.Tenant, accessesFromTargets(q.Targets, q.Limit), links)
	if err != nil {
		return false, core.New(core.PERMISSION_DENIED, parcelFloorMessage)
	}
	return above, nil
}

// resolveQueryLinks maps a query's join keys onto the parcel link type, reading
// both the unresolved and already-resolved arms. Returns ok=false on a link
// name miss and errFloorUnclassifiable when there is no catalog.
func (f *Federator) resolveQueryLinks(tenant string, q FederatedQuery) ([]parcel.Link, bool, error) {
	if len(q.Links) == 0 && len(q.ResolvedLinks) == 0 {
		return nil, true, nil
	}
	resolved := make([]catalog.EntityLink, 0, len(q.Links)+len(q.ResolvedLinks))
	resolved = append(resolved, q.ResolvedLinks...)
	if len(q.Links) > 0 {
		if f.cat == nil {
			return nil, false, errFloorUnclassifiable
		}
		for _, ref := range q.Links {
			link, err := f.cat.Link(tenant, ref.Name)
			if err != nil {
				return nil, false, nil
			}
			resolved = append(resolved, link)
		}
	}
	return parcelLinksFrom(resolved), true, nil
}

func (f *Federator) isServiceIdentity(p agent.Principal) bool {
	if f == nil || !f.bounds.A2AEnabled || f.bounds.A2AServiceAgentID == "" {
		return false
	}
	return p.AgentID == f.bounds.A2AServiceAgentID
}

func (f *Federator) refuseServiceMint(p agent.Principal) error {
	if !f.isServiceIdentity(p) {
		return nil
	}
	return core.New(core.PERMISSION_DENIED, "parcel: service identity may not mint parcels")
}

func (f *Federator) checkServiceSources(p agent.Principal, accesses parcel.AccessSet) error {
	if !f.isServiceIdentity(p) {
		return nil
	}
	allowed := f.bounds.A2AServiceSources[p.Tenant]
	for _, a := range accesses {
		if !slices.Contains(allowed, a.Source) {
			return core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		}
	}
	return nil
}

// parcelFloorMessage is the uniform refusal shared by every parcel denial, so a
// caller cannot separate "not yours" from "too sensitive for you".
const parcelFloorMessage = "parcel: caller is not the bearer"

// tableCarriesField reports whether any object the access names carries the
// field. Any, not all: one Table can denote several objects.
func tableCarriesField(src catalog.SourceSchema, a parcel.Access, field string) bool {
	for _, obj := range src.Objects {
		if a.Table != "" && obj.Name != a.Table {
			continue
		}
		if columnNamed(obj, field) != nil {
			return true
		}
	}
	return false
}

func sourceSchemaOf(u catalog.UnifiedSchema, source string) (catalog.SourceSchema, bool) {
	for _, s := range u.Sources {
		if s.Source == source {
			return s, true
		}
	}
	return catalog.SourceSchema{}, false
}

// narrowToProposer intersects the service's scope with the proposer's asserted
// scope. Fails closed on an unasserted scope and never returns All.
func narrowToProposer(service agent.Scope, asserted []string) (agent.Scope, error) {
	if len(asserted) == 0 {
		return agent.Scope{}, core.New(core.PERMISSION_DENIED, parcelFloorMessage)
	}
	out := make([]string, 0, len(asserted))
	for _, src := range asserted {
		if src == "" {
			continue
		}
		if service.Allows(src) {
			out = append(out, src)
		}
	}
	// A disjoint scope falls through rather than refusing: an early refusal leaks
	// one bit about the service's configured scope.
	return agent.Scope{Sources: out}, nil
}
