package federation

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"time"

	"strings"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type Deps interface {
	LegDeps(ctx context.Context, tenant, source string) (LegDeps, error)
}

type Federator struct {
	planner *Planner
	gov     Governors
	prov    Provenance
	deps    Deps
	cat     *catalog.UnifiedCatalog
	bounds  Bounds
	epochFn func(tenant string) string
	// scopeFn reports whether policy allows caching and which caller attributes the
	// key must pin.
	scopeFn func(tenant string) policy.ResultCacheScope
	// roles is the same resolver as Governors.Roles, so the cache key and the gate
	// agree on who a caller is.
	roles  RoleResolver
	cache  *cache.Cache // nil executes every query
	flight *flightGroup
	sealer *parcel.Sealer // nil disables parcel operations
	// redemptions is always non-nil; its ceiling decides whether it does anything.
	redemptions *redemptionLedger
}

type Option func(*Federator)

// WithCache enables the result cache and single-flight, which share one key.
func WithCache(c *cache.Cache) Option {
	return func(f *Federator) {
		f.cache = c
		f.flight = &flightGroup{}
	}
}

// Without WithAdmission the Federator is unmetered.
func WithAdmission(a *admission.Controller) Option {
	return func(f *Federator) { f.gov.Admission = a }
}

// Without WithParcelSealer, Issue, Handoff and Open refuse with FEATURE_DISABLED.
func WithParcelSealer(s *parcel.Sealer) Option {
	return func(f *Federator) { f.sealer = s }
}

func NewFederator(p *Planner, g Governors, pv Provenance, d Deps, cat *catalog.UnifiedCatalog, b Bounds, opts ...Option) *Federator {
	f := &Federator{planner: p, gov: g, prov: pv, deps: d, cat: cat, bounds: b}
	f.epochFn = func(tenant string) string { return policyEpoch(g.Policy, tenant) }
	f.scopeFn = func(tenant string) policy.ResultCacheScope { return resultCacheScope(g.Policy, tenant) }
	f.roles = g.Roles
	f.redemptions = newRedemptionLedger(nil)
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// Provenance is emitted per caller by finish, never here.
func (f *Federator) execute(ctx context.Context, p agent.Principal, pl Plan) (flightResult, error) {
	// One LegDeps per leg, not per source: concurrent legs must not share a Conn.
	// A source's pool_size must therefore be >= Bounds.MaxSources.
	deps := make([]LegDeps, 0, len(pl.Legs))
	// Every checkout is released exactly once, on every exit path.
	defer func() {
		for _, d := range deps {
			if d.Release != nil {
				d.Release()
			}
		}
	}()
	sources := make([]string, 0, len(pl.Legs))
	seenSource := make(map[string]bool, len(pl.Legs))
	for _, leg := range pl.Legs {
		d, err := f.deps.LegDeps(ctx, p.Tenant, leg.Source)
		if err != nil {
			return flightResult{}, err
		}
		deps = append(deps, d)
		// sources stays deduped: it feeds provenance and the cache key.
		if !seenSource[leg.Source] {
			seenSource[leg.Source] = true
			sources = append(sources, leg.Source)
		}
	}
	sort.Strings(sources)

	legs, err := executeLegs(ctx, f.gov, p, pl.Legs, deps, f.bounds.MaxRowsPerLeg)
	if err != nil {
		return flightResult{}, err
	}
	if pl.Aggregate != nil {
		return f.aggregate(p, pl, legs, sources)
	}
	// pl.Limit is the planner-clamped merged-row cap; exceeding it refuses.
	recs, sha, err := merge(legs, pl.Links, pl.Limit)
	if err != nil {
		return flightResult{}, err
	}
	// Truncation is measured per leg on Drained, not on merged rows: a join or a
	// residual filter can shrink a full leg below any ceiling.
	truncated := legsTruncated(pl, legs)
	// Bill one unit per leg plus one per rowsPerCostUnit drained. Only the flight
	// leader reaches execute, so cache hits bill nothing.
	if f.gov.Admission != nil {
		f.gov.Admission.ChargeCost(p, legCost(legs))
	}
	// merge refuses more than one link, so a join has exactly one right leg.
	joinedRightSource := ""
	if len(pl.Links) == 1 {
		joinedRightSource = pl.Links[0].RightSource
	}
	return flightResult{recs: recs, sha: sha, sources: sources, truncated: truncated, joinedRightSource: joinedRightSource,
		kinds: recordKinds(legs, joinedRightSource), originKinds: originKinds(legs, len(pl.Links))}, nil
}

// legsTruncated reports whether any leg drained as many rows as its pushed limit allowed.
func legsTruncated(pl Plan, legs []legRows) bool {
	for i, lr := range legs {
		if lim := pl.Legs[i].Query.Limit; lim > 0 && lr.Drained >= lim {
			return true
		}
	}
	return false
}

// rowsPerCostUnit bills a read one unit per leg plus one per this many drained rows.
const rowsPerCostUnit = 5000

func legCost(legs []legRows) int64 {
	n := int64(len(legs))
	for _, lr := range legs {
		n += int64(lr.Yielded / rowsPerCostUnit)
	}
	return n
}

// aggregate reduces the single governed leg to k-suppressed groups; its rows are never returned.
func (f *Federator) aggregate(p agent.Principal, pl Plan, legs []legRows, sources []string) (flightResult, error) {
	// Charged before compute: a deliberately failing aggregate still pays for its drain.
	if f.gov.Admission != nil {
		f.gov.Admission.ChargeCost(p, legCost(legs))
	}
	agg, err := computeAggregate(legs[0].Rows, *pl.Aggregate, legs[0].MinGroupSize)
	if err != nil {
		return flightResult{}, err
	}
	truncated := legsTruncated(pl, legs)
	// A drain that hit the ceiling is a partial aggregate; set before the hash so the digest covers it.
	agg.Complete = !truncated
	return flightResult{agg: &agg, aggSpec: pl.Aggregate, sha: agg.contentSHA(*pl.Aggregate), sources: sources,
		truncated: truncated, inputSHA: legs[0].ContentSHA}, nil
}

// finish emits this caller's provenance and returns a defensive copy, so a cache
// hit is still an audited read.
func (f *Federator) finish(ctx context.Context, p agent.Principal, fr flightResult) (FederatedResult, error) {
	extra := ""
	var agg *AggregateResult
	if fr.agg != nil {
		extra = fmt.Sprintf(" verb=aggregate agg=%s input_sha=%s complete=%t suppressed=%d",
			canonAggregateSpec(*fr.aggSpec), fr.inputSHA, fr.agg.Complete, fr.agg.Suppressed)
		c := fr.agg.clone()
		agg = &c
	}
	lineageID, err := emitFederatedProvenance(ctx, f.prov, p, fr.sources, fr.sha, extra)
	if err != nil {
		return FederatedResult{}, err
	}
	var recs []FederatedRecord
	if fr.agg == nil {
		recs = cloneRecords(fr.recs)
	}
	return FederatedResult{
		Records:    recs,
		RowCount:   len(recs),
		Sources:    append([]string(nil), fr.sources...),
		LineageID:  lineageID,
		ContentSHA: fr.sha,
		Truncated:  fr.truncated,
		Kinds:      maps.Clone(fr.kinds),

		OriginKinds: cloneOriginKinds(fr.originKinds),

		JoinedRightSource: fr.joinedRightSource,
		Aggregate:         agg,
	}, nil
}

func cloneRecords(in []FederatedRecord) []FederatedRecord {
	out := make([]FederatedRecord, len(in))
	for i, r := range in {
		fields := make(map[string]string, len(r.Fields))
		for k, v := range r.Fields {
			fields[k] = v
		}
		out[i] = FederatedRecord{Fields: fields, Origin: r.Origin}
	}
	return out
}

// Query: every caller, including cache hits and coalesced followers, emits its
// own provenance. A key-building error executes uncached.
func (f *Federator) Query(ctx context.Context, p agent.Principal, q FederatedQuery) (FederatedResult, error) {
	if f.isServiceIdentity(p) {
		return FederatedResult{}, core.New(core.PERMISSION_DENIED, "federation: service identity may not read directly")
	}
	if len(q.ResolvedLinks) > 0 {
		return FederatedResult{}, core.New(core.INVALID_QUERY, "federation: resolved_links cannot be supplied by callers")
	}
	floored, err := f.queryFloorApplies(ctx, p, q)
	if err != nil {
		// Fail closed: never rows we could not classify.
		return FederatedResult{}, err
	}
	if floored {
		if q.Aggregate != nil {
			return FederatedResult{}, core.New(core.PERMISSION_DENIED, "federation: this read requires the governed parcel workflow")
		}
		wire, err := f.Issue(ctx, p, q)
		if err != nil {
			return FederatedResult{}, err
		}
		return FederatedResult{ParcelWire: wire}, nil
	}
	return f.query(ctx, p, q, "")
}

// query with reader "" shares entries across same-scope principals. Parcel ops
// pass their own agent id: a hit gates nothing. reader must be server-derived.
func (f *Federator) query(ctx context.Context, p agent.Principal, q FederatedQuery, reader string) (FederatedResult, error) {
	if f == nil || f.planner == nil || f.deps == nil {
		return FederatedResult{}, core.New(core.SOURCE_UNAVAILABLE, "federator_unwired")
	}
	if err := p.Validate(); err != nil {
		return FederatedResult{}, core.New(core.PERMISSION_DENIED, err.Error())
	}
	ctx = policy.WithRequestCaller(ctx, policy.Caller{AgentID: p.AgentID, TenantID: p.Tenant, Channel: p.Channel})
	// Admit before planning, so a denied caller spends no planner work and never
	// coalesces.
	if f.gov.Admission != nil {
		if err := f.gov.Admission.AdmitAgent(p); err != nil {
			emitAdmissionDenial(ctx, f.prov, p, err)
			return FederatedResult{}, err
		}
	}
	pl, err := f.planner.Plan(ctx, p.Tenant, p.Scope, q)
	if err != nil {
		return FederatedResult{}, err
	}

	if f.cache == nil {
		fr, err := f.execute(ctx, p, pl)
		if err != nil {
			return FederatedResult{}, err
		}
		return f.finish(ctx, p, fr)
	}

	key, kerr := f.queryKey(ctx, p, q, reader)
	if kerr != nil {
		// Fail toward miss: governed uncached execution, never a wrong entry.
		fr, err := f.execute(ctx, p, pl)
		if err != nil {
			return FederatedResult{}, err
		}
		return f.finish(ctx, p, fr)
	}
	if v, ok := f.cache.Get(key); ok {
		return f.finish(ctx, p, v.(flightResult))
	}
	fr, _, err := f.flight.do(ctx, key, func() (flightResult, error) {
		// Re-check inside the flight: a prior leader may have filled the cache since
		// our miss.
		if v, ok := f.cache.Get(key); ok {
			return v.(flightResult), nil
		}
		fr, err := f.execute(ctx, p, pl)
		if err == nil {
			f.cache.PutSized(key, fr, fr.size())
		}
		return fr, err
	})
	if err != nil {
		return FederatedResult{}, err
	}
	return f.finish(ctx, p, fr)
}

// Catalog filters to scope, then to the caller's policy role. Operators see
// everything; a caller with no declared role gets an empty catalog.
func (f *Federator) Catalog(ctx context.Context, p agent.Principal) (catalog.UnifiedSchema, error) {
	if f == nil || f.cat == nil {
		return catalog.UnifiedSchema{}, core.New(core.SOURCE_UNAVAILABLE, "federator_unwired")
	}
	if err := p.Validate(); err != nil {
		return catalog.UnifiedSchema{}, core.New(core.PERMISSION_DENIED, err.Error())
	}
	ctx = policy.WithRequestCaller(ctx, policy.Caller{AgentID: p.AgentID, TenantID: p.Tenant, Channel: p.Channel})
	viaMCP := p.Channel == agent.ChannelMCP
	if viaMCP {
		if f.gov.Admission == nil || f.prov.Audit == nil {
			return catalog.UnifiedSchema{}, core.New(core.SOURCE_UNAVAILABLE, "mcp_catalog_unwired")
		}
		// Operator scope must never reach the unfiltered short-circuit on MCP.
		if p.Scope.All {
			return catalog.UnifiedSchema{}, core.New(core.PERMISSION_DENIED, "mcp_operator_scope")
		}
		if err := f.gov.Admission.AdmitAgent(p); err != nil {
			emitAdmissionDenial(ctx, f.prov, p, err)
			return catalog.UnifiedSchema{}, err
		}
		if f.roles == nil {
			return catalog.UnifiedSchema{}, nil
		}
	}
	u, err := f.cat.Unified(ctx, p.Tenant)
	if err != nil {
		return catalog.UnifiedSchema{}, err
	}
	if p.Scope.All {
		return u, nil
	}
	if f.roles == nil {
		return filterCatalogSchema(u, p.Scope.Allows, nil), nil
	}
	role, ok := f.roles.Role(p.RoleSubject())
	if !ok {
		return catalog.UnifiedSchema{}, nil
	}
	caller := policy.Caller{AgentID: p.AgentID, RootAgentID: p.RootAgentID, Role: role, TenantID: p.Tenant, Channel: p.Channel, Owner: p.Owner}
	aggOnly := map[string]map[string]bool{}
	objectAllowed := func(source, object string) bool {
		if catalogObjectAllowed(f.gov.Policy, caller, source, object, viaMCP, policy.VerbRead) {
			return true
		}
		// Aggregate-only objects are listed on MCP only, marked for the caller.
		if viaMCP && catalogObjectAllowed(f.gov.Policy, caller, source, object, viaMCP, policy.VerbAggregate) {
			if aggOnly[source] == nil {
				aggOnly[source] = map[string]bool{}
			}
			aggOnly[source][object] = true
			return true
		}
		return false
	}
	out := withPolicyColumns(ctx, filterCatalogSchema(u, p.Scope.Allows, objectAllowed), f.gov.Policy, f.gov.Redactions, caller, aggOnly)
	if viaMCP {
		if err := f.prov.Audit.Append(ctx, audit.Envelope{
			Topic: audit.TopicDataIntent, Tenant: p.Tenant, Timestamp: time.Now().UTC(),
			Payload: []byte("catalog_list channel=" + agent.ChannelLabel(p.Channel)),
			AgentID: p.AgentID, ParentWorkflow: p.ParentWorkflow,
			ParentAgentID: p.ParentAgentID, RootAgentID: p.RootAgentID, OwnerUserID: p.Owner,
		}); err != nil {
			return catalog.UnifiedSchema{}, err
		}
	}
	return out, nil
}

// withPolicyColumns omits, from each object, columns the caller's policy
// withholds (outside columns.include or in columns.exclude), without a marker.
func withPolicyColumns(ctx context.Context, u catalog.UnifiedSchema, svc *policy.Service, redactions RedactionSource, caller policy.Caller, aggOnly map[string]map[string]bool) catalog.UnifiedSchema {
	out := catalog.UnifiedSchema{Links: u.Links}
	for _, s := range u.Sources {
		narrowed := s
		narrowed.AggregateOnly = nil
		narrowed.Objects = make([]core.SchemaObject, len(s.Objects))
		for i, o := range s.Objects {
			narrowed.Objects[i] = o
			verb := policy.VerbRead
			if aggOnly[s.Source][o.Name] {
				verb = policy.VerbAggregate
				narrowed.AggregateOnly = append(narrowed.AggregateOnly, o.Name)
			}
			narrowed.Objects[i].Columns = policyColumns(svc, caller, s.Source, o, verb)
			if verb == policy.VerbAggregate {
				narrowed.Objects[i].Columns = aggregatableColumns(ctx, narrowed.Objects[i].Columns, svc, redactions, caller, s.Source, o.Name)
			}
		}
		out.Sources = append(out.Sources, narrowed)
	}
	return out
}

func policyColumns(svc *policy.Service, caller policy.Caller, source string, o core.SchemaObject, verb policy.Verb) []core.SchemaColumn {
	if len(o.Columns) == 0 {
		return nil
	}
	// Re-checked: a publish may swap the bundle after catalogObjectAllowed ran.
	b := svc.ActiveBundle()
	if b == nil || b.Tenant != caller.TenantID {
		return nil
	}
	op := policy.Operation{Verb: verb, Source: source, Table: o.Name}
	deny, allow := policy.MatchRules(b.Policy, caller.Role, op)
	if len(deny) > 0 || len(allow) == 0 {
		return nil
	}
	allowSet, err := policy.ResolveAllowSet(allow, caller)
	if err != nil {
		return nil
	}
	var cols []core.SchemaColumn
	for _, c := range o.Columns {
		included := !allowSet.ColumnIncludeScoped || hasFold(allowSet.ColumnInclude, c.Name)
		if included && !hasFold(allowSet.ColumnExclude, c.Name) {
			cols = append(cols, c)
		}
	}
	return cols
}

// aggregatableColumns keeps only columns checkAggregateRedactions would accept
// in group_by; a declaration lookup error lists none (fail closed).
func aggregatableColumns(ctx context.Context, cols []core.SchemaColumn, svc *policy.Service, redactions RedactionSource, caller policy.Caller, source, table string) []core.SchemaColumn {
	b := svc.ActiveBundle()
	if len(cols) == 0 || b == nil || b.Tenant != caller.TenantID {
		return nil
	}
	var rules []result.RedactionRule
	if redactions != nil {
		var err error
		if rules, err = redactions.ColumnRedactions(ctx, caller.TenantID, source, table); err != nil {
			return nil
		}
	}
	if _, allow := policy.MatchRules(b.Policy, caller.Role, policy.Operation{Verb: policy.VerbAggregate, Source: source, Table: table}); len(allow) > 0 {
		res, err := policy.ResolveAllowSet(allow, caller)
		if err != nil {
			return nil
		}
		for _, c := range res.RedactResponse {
			rules = append(rules, result.RedactionRule{Column: c, Action: result.ActionDrop})
		}
	}
	var out []core.SchemaColumn
	for _, c := range cols {
		if checkAggregateRedactions(rules, AggregateSpec{GroupBy: []string{c.Name}}) == nil {
			out = append(out, c)
		}
	}
	return out
}

func hasFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}

// filterCatalogSchema drops rejected sources and objects, sources left empty,
// and links with a dropped side.
func filterCatalogSchema(u catalog.UnifiedSchema, sourceAllowed func(source string) bool, objectAllowed func(source, object string) bool) catalog.UnifiedSchema {
	out := catalog.UnifiedSchema{}
	kept := make(map[string]bool, len(u.Sources))
	for _, s := range u.Sources {
		if !sourceAllowed(s.Source) {
			continue
		}
		objs := s.Objects
		if objectAllowed != nil {
			objs = nil
			for _, obj := range s.Objects {
				if objectAllowed(s.Source, obj.Name) {
					objs = append(objs, obj)
				}
			}
			if len(objs) == 0 {
				continue
			}
		}
		narrowed := s
		narrowed.Objects = objs
		out.Sources = append(out.Sources, narrowed)
		kept[s.Source] = true
	}
	for _, l := range u.Links {
		if kept[l.LeftSource] && kept[l.RightSource] {
			out.Links = append(out.Links, l)
		}
	}
	return out
}

// catalogObjectAllowed avoids Service.Evaluate so a listing writes no audit
// records. VerbRead, not VerbIntrospect: introspect is granted source-wide by any read rule.
func catalogObjectAllowed(svc *policy.Service, caller policy.Caller, source, table string, hideConstrained bool, verb policy.Verb) bool {
	if svc == nil {
		return false
	}
	b := svc.ActiveBundle()
	if b == nil || b.Tenant != caller.TenantID {
		return false
	}
	return policy.CatalogReadable(b.Policy, caller, policy.Operation{Verb: verb, Source: source, Table: table}, time.Now(), hideConstrained)
}
