package dynamodb

import (
	"context"
	"strconv"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// Pages are pulled synchronously in Next with no pump goroutine, so Close guarantees no further
// RPCs. Only Query and Scan plans stream; GetItem and BatchGet go through Query.
func (a *DynamoDBAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_stream_foreign_connection")
	}
	if dc.closed.Load() {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "dynamodb_stream_connection_closed")
	}
	if q.Target == "" {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_stream_target_empty")
	}
	if !tableAllowed(a.cfg.Tables, q.Target) {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_stream_unknown_table")
	}
	ks, ok := a.cfg.KeySchemas[q.Target]
	if !ok || ks.PKName == "" {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_stream_key_schema_missing")
	}
	d, gateErr := a.runGate(ctx, policy.VerbRead, q.Target, q.Projection, policy.FilterKeys(q.Filter.Root))
	if gateErr != nil {
		return nil, gateErr
	}

	plan, err := ClassifyQueryPlan(q.Filter, ks.PKName, ks.SKName, a.cfg.AllowScan)
	if err != nil {
		return nil, err
	}

	// Holds one admission slot from Open until Close.
	if err := a.admission.Acquire(ctx); err != nil {
		return nil, err
	}

	cursor, err := a.newStreamCursor(dc, q, ks, plan)
	if err != nil {
		a.admission.Release()
		return nil, err
	}
	cursor.cancel = a.cancel
	cursor.poison = a.poison
	cursor.onPoison = a.markClientPoisoned

	// Own cancel so Close interrupts an in-flight call while the caller's ctx lives on.
	streamCtx, cancel := context.WithCancel(ctx)
	return base.GovernRows(&dynamoResultStream{
		cursor:      cursor,
		streamCtx:   streamCtx,
		cancel:      cancel,
		releaseSlot: a.admission.Release,
		MapRow:      core.MapRow{Projection: q.Projection},
	}, d.RowFilter, d.RedactColumns, policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})...)
}

type dynamoStreamCursor struct {
	client   Client
	errs     *ErrMap
	capacity *CapacityTracker
	runScan  bool

	cancel   *dynamoCancel
	poison   *dynamoPoison
	onPoison func()

	queryIn QueryInput
	scanIn  ScanInput

	buf []Item
	pos int

	lastKey map[string]AttrValue

	// Distinguishes not-yet-fetched from a clean single-page end; both have a nil lastKey.
	firstPageFetched bool

	current map[string]any

	terminal error
}

func (a *DynamoDBAdapter) newStreamCursor(dc *dynamoConnection, q core.Query, ks KeySchema, plan QueryPlan) (*dynamoStreamCursor, error) {
	switch plan.Kind {
	case PlanQuery:
		keyExpr, keyNames, keyValues, err := BuildKeyCondition(q.Filter, ks.PKName, ks.SKName)
		if err != nil {
			return nil, err
		}
		in := QueryInput{
			TableName:                 q.Target,
			KeyConditionExpression:    keyExpr,
			ExpressionAttributeNames:  keyNames,
			ExpressionAttributeValues: keyValues,
			Limit:                     int32(q.Limit),
		}
		if q.Cursor != "" {
			start, cursorErr := decodeCursor(q.Cursor)
			if cursorErr != nil {
				return nil, cursorErr
			}
			in.ExclusiveStartKey = start
		}
		return &dynamoStreamCursor{client: dc.client, errs: a.errs, capacity: a.capacity, queryIn: in}, nil
	case PlanScan:
		in := ScanInput{
			TableName: q.Target,
			Limit:     int32(q.Limit),
		}
		if q.Filter.Root.Op != core.FilterOpUnspecified {
			expr, names, values, err := BuildFilterExpression(q.Filter)
			if err != nil {
				return nil, err
			}
			in.FilterExpression = expr
			in.ExpressionAttributeNames = names
			in.ExpressionAttributeValues = values
		}
		if q.Cursor != "" {
			start, cursorErr := decodeCursor(q.Cursor)
			if cursorErr != nil {
				return nil, cursorErr
			}
			in.ExclusiveStartKey = start
		}
		return &dynamoStreamCursor{client: dc.client, errs: a.errs, capacity: a.capacity, runScan: true, scanIn: in}, nil
	default:
		return nil, core.New(core.INVALID_QUERY, "dynamodb_stream_plan_unsupported")
	}
}

func (c *dynamoStreamCursor) Next(ctx context.Context) bool {
	if c.terminal != nil {
		return false
	}
	if c.pos < len(c.buf) {
		c.current = itemToMap(c.buf[c.pos])
		c.pos++
		return true
	}
	if c.firstPageFetched && len(c.lastKey) == 0 {
		return false
	}
	if err := ctx.Err(); err != nil {
		c.terminal = core.Wrap(core.QUERY_TIMEOUT, err)
		return false
	}
	if err := c.fetchNextPage(ctx); err != nil {
		c.terminal = err
		return false
	}
	c.firstPageFetched = true
	if len(c.buf) == 0 {
		// DynamoDB can return an empty page with a LastEvaluatedKey when a FilterExpression
		// excludes every item; recurse once to skip it.
		if len(c.lastKey) == 0 {
			return false
		}
		return c.Next(ctx)
	}
	c.current = itemToMap(c.buf[0])
	c.pos = 1
	return true
}

func (c *dynamoStreamCursor) fetchNextPage(ctx context.Context) error {
	armedCtx, releaseTimer := c.armCtx(ctx)
	defer releaseTimer()
	if c.runScan {
		if c.firstPageFetched {
			c.scanIn.ExclusiveStartKey = c.lastKey
		}
		out, err := c.client.Scan(armedCtx, c.scanIn)
		if err != nil {
			c.observePoison(err)
			return c.errs.Wrap(err)
		}
		c.resetPoison()
		c.capacity.Report(ctx, out.ConsumedCapacity)
		c.buf = out.Items
		c.pos = 0
		c.lastKey = out.LastEvaluatedKey
		return nil
	}
	if c.firstPageFetched {
		c.queryIn.ExclusiveStartKey = c.lastKey
	}
	out, err := c.client.Query(armedCtx, c.queryIn)
	if err != nil {
		c.observePoison(err)
		return c.errs.Wrap(err)
	}
	c.resetPoison()
	c.capacity.Report(ctx, out.ConsumedCapacity)
	c.buf = out.Items
	c.pos = 0
	c.lastKey = out.LastEvaluatedKey
	return nil
}

func (c *dynamoStreamCursor) armCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.cancel == nil {
		return ctx, func() {}
	}
	return c.cancel.Arm(ctx)
}

func (c *dynamoStreamCursor) observePoison(err error) {
	if c.poison == nil {
		return
	}
	if c.poison.Observe(err) && c.onPoison != nil {
		c.onPoison()
	}
}

func (c *dynamoStreamCursor) resetPoison() {
	if c.poison != nil {
		c.poison.Reset()
	}
}

func (c *dynamoStreamCursor) Doc() map[string]any { return c.current }

func (c *dynamoStreamCursor) Err() error { return c.terminal }

// No server-side cursor to release; pagination state is the LastEvaluatedKey.
func (c *dynamoStreamCursor) Close() error { return nil }

func itemToMap(it Item) map[string]any {
	if it == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(it))
	for k, v := range it {
		out[k] = attrValueToAny(v)
	}
	return out
}

// attrValueToAny unboxes an attribute recursively; N becomes int64, else float64, else its decimal text.
func attrValueToAny(v AttrValue) any {
	switch {
	case v.S != nil:
		return *v.S
	case v.N != nil:
		return numberToAny(*v.N)
	case v.B != nil:
		return v.B
	case v.BOOL != nil:
		return *v.BOOL
	case v.NULL != nil:
		return nil
	case v.L != nil:
		out := make([]any, len(v.L))
		for i, e := range v.L {
			out[i] = attrValueToAny(e)
		}
		return out
	case v.M != nil:
		return itemToMap(Item(v.M))
	case v.SS != nil:
		return append([]string(nil), v.SS...)
	case v.NS != nil:
		out := make([]any, len(v.NS))
		for i, n := range v.NS {
			out[i] = numberToAny(n)
		}
		return out
	case v.BS != nil:
		return append([][]byte(nil), v.BS...)
	}
	return nil
}

// float64 loses digits past ~15; the decimal text is kept only when unparseable.
func numberToAny(n string) any {
	if i, err := strconv.ParseInt(n, 10, 64); err == nil {
		return i
	}
	if f, err := strconv.ParseFloat(n, 64); err == nil {
		return f
	}
	return n
}

var _ base.DocumentCursor = (*dynamoStreamCursor)(nil)

type dynamoResultStream struct {
	cursor    *dynamoStreamCursor
	streamCtx context.Context
	cancel    context.CancelFunc

	// Called exactly once, from Close.
	releaseSlot func()

	mu     sync.Mutex
	closed bool

	current map[string]any
	termErr error

	// MapRow implements core.RowReader: projection order, else the first item's sorted keys.
	core.MapRow

	closeOnce sync.Once
}

var _ core.RowReader = (*dynamoResultStream)(nil)

func (s *dynamoResultStream) Next(ctx context.Context) bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()

	mergedCtx, cancel := mergeContexts(ctx, s.streamCtx)
	defer cancel()

	if !s.cursor.Next(mergedCtx) {
		if err := s.cursor.Err(); err != nil {
			s.termErr = err
		}
		return false
	}
	s.current = s.cursor.Doc()
	s.Set(s.current)
	return true
}

func (s *dynamoResultStream) Err() error { return s.termErr }

// The Client belongs to the adapter and is not closed here.
func (s *dynamoResultStream) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.cancel()
		_ = s.cursor.Close()
		if s.releaseSlot != nil {
			s.releaseSlot()
		}
	})
	return nil
}

// Callers must call the returned cancel to stop the merger goroutine.
func mergeContexts(a, b context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancel(a)
	go func() {
		select {
		case <-b.Done():
			cancel()
		case <-merged.Done():
		}
	}()
	return merged, cancel
}
