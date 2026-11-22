package mongodb

import (
	"context"
	"slices"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *MongoDBAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "stream_wrong_connection_type")
	}
	if mc.closed.Load() {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	if q.Target == "" {
		return nil, core.New(core.INVALID_QUERY, "stream_target_empty")
	}
	if q.Target == canaryMissingTarget {
		return nil, core.New(core.SCHEMA_NOT_FOUND, "target_not_found")
	}
	if q.Operation == core.OperationScan && !mc.cfg.AllowScan {
		return nil, core.New(core.PERMISSION_DENIED, "scan_requires_allow_scan_policy")
	}

	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, q.Target, q.Projection, policy.FilterKeys(q.Filter.Root))
	if !allow {
		return nil, gateErr
	}

	pass := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})
	projection, err := redactProjection(q.Projection, base.WithoutPass(directives.RedactColumns, pass))
	if err != nil {
		return nil, err
	}
	q.Projection = slices.DeleteFunc(slices.Clone(q.Projection), func(f string) bool { return projection[f] != 1 })
	q = mergeRowFilter(q, directives.RowFilter)

	filter, err := BuildFilterBSON(q.Filter)
	if err != nil {
		return nil, err
	}
	filter = guardArrayFields(filter, directives.RowFilter)
	opts := FindOptions{
		Projection: projection,
		Sort:       sortForQuery(q.OrderBy),
		Skip:       int64(q.Offset),
		Limit:      int64(q.Limit),
		MaxTime:    resolveMaxTime(q.Deadline, mc.cfg.StatementTimeout),
	}

	// Held until stream Close, so a long-running cursor still counts against the in-flight cap.
	if err := a.admission.Acquire(ctx); err != nil {
		return nil, err
	}

	cur, err := mc.db.Collection(q.Target).Find(ctx, filter, opts)
	if err != nil {
		a.admission.Release()
		a.recordPoison(mc.id, err)
		return nil, a.errs.Wrap(err)
	}

	docCursor := &mongoDocCursor{cur: cur}
	pumpCtx, cancel := context.WithCancel(ctx)
	out, errCh := base.StreamFromDocCursor(pumpCtx, docCursor, base.DocStreamOptions{})

	rs := &mongoResultStream{
		out:    out,
		errCh:  errCh,
		MapRow: core.MapRow{Projection: q.Projection},
	}
	rs.cleanup = func() {
		cancel()
		a.admission.Release()
	}
	return base.DropColumns(rs, directives.RedactColumns, pass...)
}

type mongoDocCursor struct {
	cur     Cursor
	current map[string]any
	err     error
}

func (c *mongoDocCursor) Next(ctx context.Context) bool {
	if c.err != nil {
		return false
	}
	if !c.cur.Next(ctx) {
		return false
	}
	doc, err := c.cur.Decode()
	if err != nil {
		c.err = err
		return false
	}
	c.current = doc
	return true
}

func (c *mongoDocCursor) Doc() map[string]any { return c.current }

func (c *mongoDocCursor) Err() error {
	if c.err != nil {
		return c.err
	}
	return c.cur.Err()
}

func (c *mongoDocCursor) Close() error {
	return c.cur.Close(context.Background())
}

type mongoResultStream struct {
	out     <-chan map[string]any
	errCh   <-chan error
	cleanup func()
	core.MapRow
	current   map[string]any
	termErr   error
	done      bool
	closeOnce sync.Once
}

func (s *mongoResultStream) Next(ctx context.Context) bool {
	if s.done {
		return false
	}
	select {
	case doc, ok := <-s.out:
		if !ok {
			s.done = true
			s.termErr = <-s.errCh
			return false
		}
		s.current = doc
		s.Set(doc)
		return true
	case <-ctx.Done():
		s.done = true
		s.termErr = core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		return false
	}
}

var _ core.RowReader = (*mongoResultStream)(nil)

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

func (s *mongoResultStream) Err() error { return s.termErr }

func (s *mongoResultStream) Close() error {
	s.closeOnce.Do(func() {
		if s.cleanup != nil {
			s.cleanup()
		}
	})
	return nil
}

// $eq/$in match array elements, so every policy-filtered path must also be "not an array".
// The guard sits outside the policy tree so a NOT cannot invert it.
func guardArrayFields(filter map[string]any, policyFilter core.FilterDoc) map[string]any {
	var paths []string
	var walk func(n core.FilterNode)
	walk = func(n core.FilterNode) {
		for i, r := range n.Field {
			if r == '.' {
				paths = append(paths, n.Field[:i])
			}
		}
		if n.Field != "" {
			paths = append(paths, n.Field)
		}
		for _, c := range n.Children {
			walk(c)
		}
	}
	walk(policyFilter.Root)
	if len(paths) == 0 {
		return filter
	}
	slices.Sort(paths)
	clauses := []any{filter}
	for _, p := range slices.Compact(paths) {
		clauses = append(clauses, map[string]any{p: map[string]any{"$not": map[string]any{"$type": "array"}}})
	}
	return map[string]any{"$and": clauses}
}
