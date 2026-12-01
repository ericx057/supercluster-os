package mongodb

import (
	"context"
	"strconv"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

const canaryMissingTarget = "missing"

func (a *MongoDBAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.Result{}, core.New(core.INTERNAL_ERROR, "query_wrong_connection_type")
	}
	if mc.closed.Load() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	if q.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "query_target_empty")
	}
	if q.Target == canaryMissingTarget {
		return core.Result{}, core.New(core.SCHEMA_NOT_FOUND, "target_not_found")
	}
	if q.Operation == core.OperationScan && !mc.cfg.AllowScan {
		return core.Result{}, core.New(
			core.PERMISSION_DENIED,
			"scan_requires_allow_scan_policy",
		)
	}

	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, q.Target, q.Projection, policy.FilterKeys(q.Filter.Root))
	if !allow {
		return core.Result{}, gateErr
	}
	projection, err := redactProjection(q.Projection, directives.RedactColumns)
	if err != nil {
		return core.Result{}, err
	}
	q = mergeRowFilter(q, directives.RowFilter)

	filter, err := BuildFilterBSON(q.Filter)
	if err != nil {
		return core.Result{}, err
	}
	filter = guardArrayFields(filter, directives.RowFilter)

	for _, f := range q.Projection {
		if f != "" {
			if err := validateField(f); err != nil {
				return core.Result{}, err
			}
		}
	}
	for _, s := range q.OrderBy {
		if s.Field != "" {
			if err := validateField(s.Field); err != nil {
				return core.Result{}, err
			}
		}
	}

	opts := FindOptions{
		Projection: projection,
		Sort:       sortForQuery(q.OrderBy),
		Skip:       int64(q.Offset),
		Limit:      int64(q.Limit),
		MaxTime:    resolveMaxTime(q.Deadline, mc.cfg.StatementTimeout),
	}

	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	res, err := a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		return a.execFind(ctx, mc, q, filter, opts)
	})
	if err == nil && len(directives.RedactColumns) > 0 {
		res = res.WithRedaction(directives.RedactColumns)
	}
	return res, err
}

// Refuses a projected parent of a redacted sub-path, and a projection of only redacted paths
// (which would widen to every other field). Paths match across case and NFC.
func redactProjection(fields, redact []string) (map[string]int, error) {
	if len(redact) == 0 {
		return projectionForQuery(fields), nil
	}
	isSameOrUnder := func(path, parent string) bool {
		return result.SameColumn(path, parent) || len(path) > len(parent) && result.SameColumn(path[:len(parent)+1], parent+".")
	}
	var keep []string
	for _, f := range fields {
		redacted := false
		for _, r := range redact {
			if isSameOrUnder(f, r) {
				redacted = true
			} else if isSameOrUnder(r, f) {
				return nil, core.New(core.FEATURE_DISABLED, "query_redacted_subpath_under_projected_field")
			}
		}
		if !redacted {
			keep = append(keep, f)
		}
	}
	if out := projectionForQuery(keep); len(out) > 0 {
		return out, nil
	}
	if len(fields) > 0 {
		return nil, core.New(core.FEATURE_DISABLED, "query_projection_only_redacted_fields")
	}
	out := make(map[string]int, len(redact))
	for _, r := range redact {
		out[r] = 0
	}
	return out, nil
}

func (a *MongoDBAdapter) execFind(ctx context.Context, mc *mongoConnection, q core.Query, filter map[string]any, opts FindOptions) (core.Result, error) {
	coll := mc.db.Collection(q.Target)
	cursor, err := coll.Find(ctx, filter, opts)
	if err != nil {
		a.recordPoison(mc.id, err)
		return core.Result{}, a.errs.Wrap(err)
	}
	defer func() { _ = cursor.Close(context.Background()) }()

	threshold := a.StreamThreshold()
	var rowCount int64
	truncated := false
	for cursor.Next(ctx) {
		rowCount++
		if int(rowCount) >= threshold {
			truncated = true
			break
		}
	}
	if cerr := cursor.Err(); cerr != nil {
		a.recordPoison(mc.id, cerr)
		return core.Result{}, a.errs.Wrap(cerr)
	}

	return core.Result{
		ResultID:       "mongo-result-" + strconv.FormatInt(rowCount, 10) + "-" + mc.id,
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
		Truncated:      truncated,
		Consistency:    q.Consistency,
	}, nil
}

func projectionForQuery(fields []string) map[string]int {
	if len(fields) == 0 {
		return nil
	}
	out := make(map[string]int, len(fields))
	for _, f := range fields {
		if f == "" {
			continue
		}
		out[f] = 1
	}
	return out
}

func sortForQuery(clauses []core.SortClause) map[string]int {
	if len(clauses) == 0 {
		return nil
	}
	out := make(map[string]int, len(clauses))
	for _, c := range clauses {
		if c.Field == "" {
			continue
		}
		if c.Direction == core.SortDesc {
			out[c.Field] = -1
		} else {
			out[c.Field] = 1
		}
	}
	return out
}

func resolveMaxTime(deadline, statementTimeout time.Duration) time.Duration {
	if deadline > 0 && (statementTimeout == 0 || deadline < statementTimeout) {
		return deadline
	}
	return statementTimeout
}
