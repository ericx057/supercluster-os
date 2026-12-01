package federation

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	"github.com/ericx057/supercluster-dataplane/data/federation/pool"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/residency"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type LegDeps struct {
	Adapter core.Adapter
	Conn    core.Connection
	Region  residency.Region
	Op      policy.Operation
	Caller  policy.Caller
	Meta    result.PolicyMeta
	// RateCeilingPerMin 0 means undeclared; admission substitutes its fail-safe
	// default, never unlimited.
	RateCeilingPerMin int
	// Release, when non-nil, returns Conn to its pool exactly once per source. A Conn
	// is one backend checkout and must not be shared across concurrent legs.
	Release func()
}

// Governors.Policy lets a leg re-resolve the allow directives that the Gate's sanitised
// Decision strips.
type Governors struct {
	Gate     *policy.Gate
	Policy   *policy.Service
	Enforcer *residency.DefaultEnforcer
	Pipeline *result.Pipeline
	Permits  *pool.Pool // nil fails every leg closed
	// Redactions resolves per-column redaction declarations; nil applies none.
	Redactions RedactionSource
	// Admission nil means unmetered.
	Admission *admission.Controller
	// Roles resolves the policy role a caller is evaluated as; nil evaluates every
	// caller as LegDeps.Caller.
	Roles RoleResolver
	// Residency feeds the cache key: a hit never reaches a leg, so a mutable
	// residency policy needs it. Nil only where the policy cannot change at runtime.
	Residency ResidencyEpoch
}

// ResidencyEpoch must change whenever the tenant's residency policy changes.
type ResidencyEpoch interface {
	ResidencyEpoch(tenant string) string
}

// RoleResolver ok=false DENIES: an agent missing from declared roles is not
// authorised.
type RoleResolver interface {
	Role(agentID string) (role string, ok bool)
}

// legCaller overlays the per-request agent onto the shared boot-time
// LegDeps.Caller.
func legCaller(ctx context.Context, g Governors, p agent.Principal, d LegDeps) (policy.Caller, error) {
	c := d.Caller
	if p.AgentID != "" {
		c.AgentID = p.AgentID
		c.RootAgentID = p.RootAgentID
	}
	if p.Tenant != "" {
		c.TenantID = p.Tenant
	}
	c.Channel = p.Channel
	// The shared boot-time Caller must never supply a user to the audit trail.
	c.Owner = p.Owner
	if g.Roles == nil {
		return c, nil
	}
	role, ok := g.Roles.Role(p.RoleSubject())
	if !ok {
		// No policy.Decision exists yet, so the refusal is recorded directly.
		refused := c
		refused.Role = ""
		if g.Policy != nil {
			if err := g.Policy.RecordRefusal(ctx, refused, d.Op, policy.ReasonMissingRole); err != nil {
				slog.ErrorContext(ctx, "federation: refusal record failed", "error", err, "agent_id", p.AgentID)
			}
		}
		return policy.Caller{}, core.New(core.PERMISSION_DENIED, string(policy.ReasonMissingRole))
	}
	c.Role = role
	return c, nil
}

// RedactionSource is consulted per object: two tables in one source can share
// a column name under different declarations.
type RedactionSource interface {
	ColumnRedactions(ctx context.Context, tenant, source, table string) ([]result.RedactionRule, error)
}

// withDeclaredRedactions: policy directives win over annotations, except
// ActionNone. A lookup error fails the leg rather than risk a cleartext column.
func withDeclaredRedactions(ctx context.Context, src RedactionSource, meta result.PolicyMeta, tenant, source, table string) (result.PolicyMeta, error) {
	if src == nil || table == "" {
		return meta, nil
	}
	declared, err := src.ColumnRedactions(ctx, tenant, source, table)
	if err != nil {
		if ce, ok := errors.AsType[*core.Error](err); ok {
			return result.PolicyMeta{}, ce
		}
		return result.PolicyMeta{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	if len(declared) == 0 {
		return meta, nil
	}
	out := meta
	out.Rules = append([]result.RedactionRule(nil), meta.Rules...)
	for _, rule := range declared {
		idx := -1
		for i, existing := range out.Rules {
			if strings.EqualFold(existing.Column, rule.Column) {
				idx = i
				break
			}
		}
		switch {
		case idx == -1:
			out.Rules = append(out.Rules, rule)
		case out.Rules[idx].Action == result.ActionNone:
			out.Rules[idx] = rule
		}
	}
	return out, nil
}

type legRows struct {
	Source string
	Object string
	Rows   []result.Row
	// Drained counts backend rows before the residual filter; it feeds only the
	// truncation check.
	Drained int
	// Yielded is how many rows the adapter handed the plane; spend bills on it
	// so cost never carries the pre-filter (cross-tenant) count.
	Yielded    int
	ContentSHA string
	// MinGroupSize is the caller role's k on an aggregate leg; 0 on a row read.
	MinGroupSize int
}

// minGroupEstimateUnavailable is policy.Aggregation's "no estimate" value: the
// plane never claims a group size before the drain.
const minGroupEstimateUnavailable = -1

// executeLeg runs residency, gate, drain, then redaction, each fail-closed.
// Residual predicates apply after redaction so ContentSHA covers filtered rows.
func executeLeg(ctx context.Context, g Governors, p agent.Principal, leg Leg, d LegDeps, maxRows int) (legRows, error) {
	// A template naming a different source is mis-wired Deps: refuse rather than
	// gate one source while reading another.
	if d.Op.Source != "" && d.Op.Source != leg.Source {
		return legRows{}, core.New(core.INTERNAL_ERROR, "leg_deps_source_mismatch")
	}
	d.Op.Table = leg.Query.Target
	d.Op.Columns = append([]string(nil), leg.Query.Projection...)
	if leg.Agg != nil {
		d.Op.Verb = policy.VerbAggregate
		d.Op.Aggregate = &policy.Aggregation{GroupBy: slices.Sorted(slices.Values(leg.Agg.GroupBy)), Funcs: leg.Agg.Funcs(), MinGroupEstimate: minGroupEstimateUnavailable}
		// Predicates reach CEL op.filters and the approval digest; row reads keep Filters nil.
		d.Op.Filters = aggregateFilters(leg.Query.Filter, leg.Residual)
	}

	if g.Enforcer == nil {
		return legRows{}, core.New(core.INTERNAL_ERROR, "leg_no_enforcer")
	}
	residencyDecision, err := g.Enforcer.CheckRequest(ctx, d.Meta.Tenant, d.Region)
	if err != nil {
		return legRows{}, err
	}
	if !residencyDecision.Allowed {
		return legRows{}, core.New(core.RESIDENCY_VIOLATION, residencyDecision.Reason)
	}

	caller, err := legCaller(ctx, g, p, d)
	if err != nil {
		return legRows{}, err
	}
	leg, d.Op, err = resolveColumns(g.Policy, caller, d.Op, leg)
	if err != nil {
		return legRows{}, err
	}
	if leg.Agg != nil && g.Policy != nil {
		if err := precheckAggregateRedactions(ctx, g, caller, d, leg); err != nil {
			return legRows{}, err
		}
	}
	gateResult := g.Gate.Check(ctx, policy.AdapterRequest{Op: d.Op, Caller: caller})
	if !gateResult.Allow {
		if gateResult.Err != nil {
			return legRows{}, gateResult.Err
		}
		return legRows{}, core.New(core.PERMISSION_DENIED, "leg_denied")
	}
	// Directive recovery needs the Service; without it a row_filter-only
	// mandate (Outcome AllowWithRedaction) would be silently dropped.
	if g.Policy == nil {
		return legRows{}, core.New(core.INTERNAL_ERROR, "leg_no_policy_service")
	}
	meta, err := applyDirectives(g.Policy, caller, d, gateResult.Decision.Outcome)
	if err != nil {
		return legRows{}, err
	}
	mandated := meta.RowFilter
	// Drain the row filter's unprojected columns after the gate, then strip them before the hash.
	asked := requestedColumns(leg)
	leg, hidden := widenForRowFilter(leg, meta.RowFilter)
	meta = withResidual(meta, leg.Residual)
	meta, err = withDeclaredRedactions(ctx, g.Redactions, meta, d.Meta.Tenant, leg.Source, leg.Query.Target)
	if err != nil {
		return legRows{}, err
	}
	minGroupSize := 0
	if leg.Agg != nil {
		rules, err := withRedactResponse(g.Policy, caller, d.Op, meta.Rules)
		if err != nil {
			return legRows{}, err
		}
		if err := checkAggregateRedactions(rules, *leg.Agg); err != nil {
			return legRows{}, err
		}
		b := g.Policy.ActiveBundle()
		if b == nil || b.Tenant != caller.TenantID {
			return legRows{}, core.New(core.INTERNAL_ERROR, "leg_no_policy_bundle")
		}
		minGroupSize = policy.MinGroupSize(b.Policy, caller.Role)
	}

	// Checked before a permit is requested so denied work never queues.
	if g.Admission != nil {
		if err := g.Admission.AdmitBackend(d.Meta.Tenant, leg.Source, d.RateCeilingPerMin); err != nil {
			return legRows{}, err
		}
	}

	if g.Permits == nil {
		return legRows{}, core.New(core.INTERNAL_ERROR, "leg_no_pool")
	}
	release, err := g.Permits.Acquire(ctx, pool.Key{Tenant: d.Meta.Tenant, Source: leg.Source}, p.Class, admission.Cohort(p))
	if err != nil {
		return legRows{}, err
	}

	// d.Op is an aggregate only on an aggregate leg, whose rows never leave raw.
	meta, hidden, withheld := dropAfterRowFilter(meta, hidden, asked)
	rows, base, err := drainRows(policy.WithAuthorizedRead(ctx, caller, d.Op, withheld...), d.Adapter, d.Conn, leg.Query, maxRows, allowedColumns(leg), leg.Source)
	release()
	if err != nil {
		return legRows{}, err
	}

	if g.Pipeline == nil {
		return legRows{}, core.New(core.INTERNAL_ERROR, "leg_no_pipeline")
	}
	if err := mandatedFieldsReadable(mandated, rows, meta.Rules); err != nil {
		return legRows{}, err
	}
	out, err := g.Pipeline.ProcessWithout(ctx, rows, meta, base, hidden, withheld...)
	if err != nil {
		return legRows{}, err
	}
	return legRows{Source: leg.Source, Object: leg.Query.Target, Rows: out.Rows, Drained: int(base.RowCount), Yielded: len(rows), ContentSHA: out.Result.ContentSHA256, MinGroupSize: minGroupSize}, nil
}

// executeLegs fails the whole query on any leg error. deps is one entry per
// leg, not per source: a Conn must not be shared across concurrent legs.
func executeLegs(ctx context.Context, g Governors, p agent.Principal, legs []Leg, deps []LegDeps, maxRows int) ([]legRows, error) {
	if len(deps) != len(legs) {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "leg_deps_missing")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	out := make([]legRows, len(legs))
	errs := make([]error, len(legs))
	var wg sync.WaitGroup
	for i, leg := range legs {
		wg.Add(1)
		go func(i int, leg Leg) {
			defer wg.Done()
			lr, err := executeLeg(ctx, g, p, leg, deps[i], maxRows)
			if err != nil {
				errs[i] = err
				cancel()
				return
			}
			out[i] = lr
		}(i, leg)
	}
	wg.Wait()

	// Prefer the causal error over a sibling's cancellation.
	var first error
	for _, err := range errs {
		if err == nil {
			continue
		}
		if !isCanceled(err) {
			return nil, err
		}
		if first == nil {
			first = err
		}
	}
	if first != nil {
		return nil, first
	}
	return out, nil
}

func isCanceled(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ce *core.Error
	return errors.As(err, &ce) && ce.Code == core.CONTEXT_CANCELED
}

// applyDirectives folds the Gate-stripped directives into meta. Mandated columns
// get ActionDrop, which needs no key material; ActionNone never shadows a mandate.
func applyDirectives(svc *policy.Service, caller policy.Caller, d LegDeps, outcome policy.Outcome) (result.PolicyMeta, error) {
	cols, rowFilter, err := resolveDirectives(svc, caller, d.Op)
	if err != nil {
		// A row_filter that fails to compile against this caller denies.
		return result.PolicyMeta{}, core.New(core.INTERNAL_ERROR, err.Error())
	}

	// Redaction is mandated but nothing was recovered: refuse rather than surface
	// unredacted rows.
	if outcome == policy.OutcomeAllowWithRedaction && len(cols) == 0 && rowFilter.Root.Op == core.FilterOpUnspecified {
		return result.PolicyMeta{}, core.New(core.FEATURE_DISABLED, "leg_directives_unresolved")
	}

	meta := d.Meta
	if rowFilter.Root.Op != core.FilterOpUnspecified {
		meta = withResidual(meta, []core.FilterNode{rowFilter.Root})
	}
	if len(cols) == 0 {
		return meta, nil
	}
	out := meta
	out.Rules = append([]result.RedactionRule(nil), meta.Rules...)
	for _, col := range cols {
		idx := -1
		for i, r := range out.Rules {
			if strings.EqualFold(r.Column, col) {
				idx = i
				break
			}
		}
		switch {
		case idx == -1:
			out.Rules = append(out.Rules, result.RedactionRule{Column: col, Action: result.ActionDrop})
		case out.Rules[idx].Action == result.ActionNone:
			out.Rules[idx] = result.RedactionRule{Column: col, Action: result.ActionDrop}
		}
	}
	return out, nil
}

// resolveDirectives recovers what Decision.Sanitise strips. An empty recovery is
// not "no restrictions"; the caller fails closed on it.
func resolveDirectives(svc *policy.Service, caller policy.Caller, op policy.Operation) ([]string, core.FilterDoc, error) {
	resolved, ok, err := policy.ResolveActiveDirectives(svc, caller, op)
	if err != nil || !ok {
		return nil, core.FilterDoc{}, err
	}
	return append([]string(nil), resolved.ColumnExclude...), resolved.RowFilter, nil
}

// withResidual ANDs residual predicates into meta.RowFilter, which runs after
// redaction and before the hasher.
func withResidual(meta result.PolicyMeta, residual []core.FilterNode) result.PolicyMeta {
	if len(residual) == 0 {
		return meta
	}
	nodes := residual
	if meta.RowFilter.Root.Op != core.FilterOpUnspecified {
		nodes = append([]core.FilterNode{meta.RowFilter.Root}, residual...)
	}
	root := nodes[0]
	if len(nodes) > 1 {
		root = core.FilterNode{Op: core.FilterOpAnd, Children: nodes}
	}
	out := meta
	out.RowFilter = core.FilterDoc{Root: root}
	return out
}

// widenForRowFilter adds the row filter's columns the projection lacks and returns them.
// An empty projection already reads every column; residuals are excluded as the backend lacks them.
func widenForRowFilter(leg Leg, filter core.FilterDoc) (Leg, []string) {
	if len(leg.Query.Projection) == 0 {
		return leg, nil
	}
	var extra []string
	for _, f := range filterFields(filter) {
		if !containsSameColumn(leg.Query.Projection, f) && !containsSameColumn(extra, f) {
			extra = append(extra, f)
		}
	}
	if len(extra) == 0 {
		return leg, nil
	}
	leg.Query.Projection = slices.Concat(leg.Query.Projection, extra)
	return leg, extra
}

func containsSameColumn(cols []string, target string) bool {
	for _, c := range cols {
		if result.SameColumn(c, target) {
			return true
		}
	}
	return false
}

func mandatedFieldsReadable(filter core.FilterDoc, rows []result.Row, rules []result.RedactionRule) error {
	if len(rows) == 0 {
		return nil
	}
	fields := filterFields(filter)
	for _, f := range fields {
		for _, row := range rows {
			if !slices.ContainsFunc(row.Columns, func(c result.Column) bool { return result.SameColumn(c.Name, f) }) {
				return core.New(core.FEATURE_DISABLED, "leg_row_filter_column_absent")
			}
		}
		if slices.ContainsFunc(rules, func(r result.RedactionRule) bool {
			return result.SameColumn(r.Column, f) && r.Action != result.ActionNone
		}) {
			return core.New(core.FEATURE_DISABLED, "leg_row_filter_column_redacted")
		}
	}
	return nil
}

// dropAfterRowFilter hides drop-ruled columns only the mandated filter reads, so
// the filter sees them before they are stripped. Dotted fields keep their rule.
func dropAfterRowFilter(meta result.PolicyMeta, hidden, asked []string) (out result.PolicyMeta, _ []string, withheld []string) {
	out = meta
	for _, f := range filterFields(meta.RowFilter) {
		if containsFold(asked, f) || strings.Contains(f, ".") {
			continue
		}
		i := slices.IndexFunc(out.Rules, func(r result.RedactionRule) bool { return result.SameColumn(r.Column, f) })
		if i < 0 || out.Rules[i].Action != result.ActionDrop {
			continue
		}
		out.Rules = slices.Delete(slices.Clone(out.Rules), i, i+1)
		withheld = append(withheld, f)
		if !slices.Contains(hidden, f) {
			hidden = append(slices.Clone(hidden), f)
		}
	}
	return out, hidden, withheld
}

// maxRowsCeiling caps buffering regardless of caller MaxRows. Rows, not bytes:
// the pipeline Limiter bounds bytes after the drain.
const maxRowsCeiling = 50000

// drainRows fails closed with RESULT_TOO_LARGE past maxRows and FEATURE_DISABLED
// when the stream is not a core.RowReader.
func drainRows(ctx context.Context, ad core.Adapter, conn core.Connection, q core.Query, maxRows int, allowed []string, source string) ([]result.Row, core.Result, error) {
	if maxRows <= 0 || maxRows > maxRowsCeiling {
		maxRows = maxRowsCeiling
	}
	stream, err := ad.Stream(ctx, conn, q)
	if err != nil {
		return nil, core.Result{}, asCoreError(err)
	}
	defer func() { _ = stream.Close() }()

	reader, ok := stream.(core.RowReader)
	if !ok {
		return nil, core.Result{}, core.New(core.FEATURE_DISABLED, "adapter_no_rowreader: source "+source)
	}

	var (
		out  []result.Row
		cols []string
		keep []bool
	)
	for stream.Next(ctx) {
		if len(out) >= maxRows {
			return nil, core.Result{}, core.New(core.RESULT_TOO_LARGE, "govquery_exceeds_max")
		}
		if cols == nil {
			cols = reader.Columns()
			keep = projectionMask(cols, allowed)
			// A silent drop is indistinguishable from a total one, so log it.
			if keep != nil {
				slog.WarnContext(ctx, "federation: adapter returned columns the request never named",
					"source", source, "dropped", droppedColumns(cols, keep))
			}
		}
		out = append(out, toRow(cols, reader.Row(), keep))
	}
	if err := stream.Err(); err != nil {
		return nil, core.Result{}, asCoreError(err)
	}
	// An adapter that filters in-process (base.GovernRows) read more backend rows than it yielded.
	scanned := len(out)
	if counter, ok := stream.(interface{ Scanned() int }); ok && counter.Scanned() > scanned {
		scanned = counter.Scanned()
	}
	return out, core.Result{RowCount: int64(scanned)}, nil
}

// allowedColumns is the projection plus every predicate field, since residuals
// run in-plane after the drain. Nil when no projection was declared.
func allowedColumns(leg Leg) []string {
	if len(leg.Query.Projection) == 0 {
		return nil
	}
	out := append([]string(nil), leg.Query.Projection...)
	out = append(out, filterFields(leg.Query.Filter)...)
	for _, r := range leg.Residual {
		out = append(out, filterFields(core.FilterDoc{Root: r})...)
	}
	return out
}

// projectionMask marks which returned columns the request named, so an
// over-returning adapter cannot leak unclassified columns. Nil keeps all.
func projectionMask(cols, projection []string) []bool {
	if len(projection) == 0 {
		return nil
	}
	mask := make([]bool, len(cols))
	extra := false
	for i, c := range cols {
		mask[i] = containsFold(projection, c)
		if !mask[i] {
			extra = true
		}
	}
	if !extra {
		return nil
	}
	return mask
}

func droppedColumns(cols []string, keep []bool) []string {
	var out []string
	for i, c := range cols {
		if i >= len(keep) || !keep[i] {
			out = append(out, c)
		}
	}
	return out
}

// toRow copies values out of the reader-owned slice. Under a mask, a value past
// its end is dropped rather than carried unnamed.
func toRow(cols []string, vals []any, keep []bool) result.Row {
	columns := make([]result.Column, 0, len(vals))
	for i, v := range vals {
		if keep != nil && (i >= len(keep) || !keep[i]) {
			continue
		}
		name := ""
		if i < len(cols) {
			name = cols[i]
		}
		columns = append(columns, result.Column{Name: name, Kind: kindOf(v), Value: valueOf(v)})
	}
	return result.Row{Columns: columns}
}

// Unknown types fall back to their string form so no value is silently dropped.
func kindOf(v any) result.ColumnKind {
	v = widen(v)
	switch v.(type) {
	case nil:
		return result.KindNull
	case string:
		return result.KindString
	case int64:
		return result.KindInt64
	case float64:
		return result.KindFloat64
	case bool:
		return result.KindBool
	case []byte:
		return result.KindBytes
	case time.Time:
		return result.KindTime
	default:
		return result.KindString
	}
}

func valueOf(v any) result.Value {
	switch t := widen(v).(type) {
	case nil:
		return result.Value{IsNull: true}
	case string:
		return result.Value{StringVal: t}
	case int64:
		return result.Value{Int64Val: t}
	case float64:
		return result.Value{Float64Val: t}
	case bool:
		return result.Value{BoolVal: t}
	case []byte:
		b := make([]byte, len(t))
		copy(b, t)
		return result.Value{BytesVal: b}
	case time.Time:
		return result.Value{TimeVal: t}
	default:
		return result.Value{StringVal: fmt.Sprintf("%v", t)}
	}
}

// widen lifts narrow driver numbers (pgx INT is int32) to int64/float64 and resolves driver.Valuers
// (pgtype.Numeric) to their own value; a uint64 beyond int64 is left as is.
func widen(v any) any {
	switch t := v.(type) {
	case driver.Valuer:
		if dv, err := t.Value(); err == nil {
			return widen(dv)
		}
	case int:
		return int64(t)
	case int8:
		return int64(t)
	case int16:
		return int64(t)
	case int32:
		return int64(t)
	case uint8:
		return int64(t)
	case uint16:
		return int64(t)
	case uint32:
		return int64(t)
	case uint64:
		if t <= math.MaxInt64 {
			return int64(t)
		}
	case float32:
		return float64(t)
	}
	return v
}

// asCoreError wraps any non-*core.Error as INTERNAL_ERROR.
func asCoreError(err error) error {
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}
	return core.New(core.INTERNAL_ERROR, "leg_stream_failed")
}

// aggregateFilters maps each predicate field to its sorted path-prefixed operands plus a whole-tree
// hash, marked policy.NonConjunctive when only under OR/NOT; nil when there is no predicate.
func aggregateFilters(pushed core.FilterDoc, residual []core.FilterNode) map[string]string {
	roots := residual
	if pushed.Root.Op != core.FilterOpUnspecified {
		roots = append([]core.FilterNode{pushed.Root}, residual...)
	}
	ops := map[string][]string{}
	var walk func(n core.FilterNode, path string)
	walk = func(n core.FilterNode, path string) {
		if n.Field != "" {
			ops[n.Field] = append(ops[n.Field], path+canonOperand(n))
		}
		if path != "" || n.Op != core.FilterOpAnd {
			path += n.Op.String() + "/"
		}
		for _, c := range n.Children {
			walk(c, path)
		}
	}
	for _, r := range roots {
		walk(r, "")
	}
	if len(ops) == 0 {
		return nil
	}
	top := canonTerms(roots, core.FilterOpAnd)
	slices.Sort(top)
	tree := sha256.Sum256([]byte("and(" + strings.Join(top, ",") + ")"))
	conjunctive := policy.ConjunctiveFields(roots...)
	out := make(map[string]string, len(ops))
	for f, o := range ops {
		slices.Sort(o)
		out[f] = strings.Join(o, ";") + "#tree:" + hex.EncodeToString(tree[:])
		if !conjunctive[f] {
			out[f] = policy.NonConjunctive + out[f]
		}
	}
	return out
}

// canonTerms renders nodes as operands of op, splicing nested same-op AND/OR nodes into it.
func canonTerms(nodes []core.FilterNode, op core.FilterOp) []string {
	var out []string
	for _, n := range nodes {
		if n.Field == "" && n.Op == op && (op == core.FilterOpAnd || op == core.FilterOpOr) {
			out = append(out, canonTerms(n.Children, op)...)
			continue
		}
		out = append(out, canonTree(n))
	}
	return out
}

// canonTree is an unambiguous whole-subtree encoding; AND/OR operands are sorted since they commute.
func canonTree(n core.FilterNode) string {
	if n.Field != "" || len(n.Children) == 0 {
		return strconv.Quote(n.Field) + canonOperand(n)
	}
	terms := canonTerms(n.Children, n.Op)
	if n.Op == core.FilterOpAnd || n.Op == core.FilterOpOr {
		slices.Sort(terms)
	}
	return n.Op.String() + "(" + strings.Join(terms, ",") + ")"
}

// canonOperand renders a leaf as op(kind:"value",...); values are quoted so the form is unambiguous.
func canonOperand(n core.FilterNode) string {
	vals := make([]string, len(n.Values))
	for i, v := range n.Values {
		raw, ok := core.UnwrapPlaintext(v)
		switch b, isBytes := raw.([]byte); {
		case !ok:
			vals[i] = v.Kind().String() + ":nil"
		case isBytes:
			vals[i] = v.Kind().String() + ":" + strconv.Quote(hex.EncodeToString(b))
		default:
			vals[i] = v.Kind().String() + ":" + strconv.Quote(fmt.Sprint(raw))
		}
	}
	return n.Op.String() + "(" + strings.Join(vals, ",") + ")"
}

// precheckAggregateRedactions refuses an unservable spec before the gate can file an approval for it.
// The post-gate check stays authoritative; it also sees the allow directives.
func precheckAggregateRedactions(ctx context.Context, g Governors, caller policy.Caller, d LegDeps, leg Leg) error {
	// No allow match, or any deny match, means the gate denies; refusing here would name masked columns.
	if _, ok, err := policy.ResolveActiveDirectives(g.Policy, caller, d.Op); err != nil || !ok {
		return nil
	}
	b := g.Policy.ActiveBundle()
	if b == nil || b.Tenant != caller.TenantID {
		return nil
	}
	if deny, _ := policy.MatchRules(b.Policy, caller.Role, d.Op); len(deny) > 0 {
		return nil
	}
	meta, err := withDeclaredRedactions(ctx, g.Redactions, d.Meta, d.Meta.Tenant, leg.Source, leg.Query.Target)
	if err != nil {
		return err
	}
	rules, err := withRedactResponse(g.Policy, caller, d.Op, meta.Rules)
	if err != nil {
		return err
	}
	return checkAggregateRedactions(rules, *leg.Agg)
}

// withRedactResponse adds the allow set's redact_response columns as drop rules, as discovery does.
func withRedactResponse(svc *policy.Service, caller policy.Caller, op policy.Operation, rules []result.RedactionRule) ([]result.RedactionRule, error) {
	resolved, ok, err := policy.ResolveActiveDirectives(svc, caller, op)
	if err != nil {
		return nil, core.New(core.INTERNAL_ERROR, err.Error())
	}
	if !ok || len(resolved.RedactResponse) == 0 {
		return rules, nil
	}
	out := slices.Clone(rules)
	for _, c := range resolved.RedactResponse {
		out = append(out, result.RedactionRule{Column: c, Action: result.ActionDrop})
	}
	return out, nil
}
