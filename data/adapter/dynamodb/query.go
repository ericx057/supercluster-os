package dynamodb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// AWS hard limit per BatchGetItem request.
const dynamoMaxBatchGetSize = 100

// DynamoDB usually converges in one or two passes; more would mask runaway throttling.
const dynamoUnprocessedRetryBudget = 8

type QueryPlanKind int

const (
	PlanUnspecified QueryPlanKind = iota
	PlanGetItem
	PlanBatchGet
	PlanQuery
	// Only when AllowScan; otherwise FEATURE_DISABLED.
	PlanScan
)

func (k QueryPlanKind) String() string {
	switch k {
	case PlanGetItem:
		return "get_item"
	case PlanBatchGet:
		return "batch_get"
	case PlanQuery:
		return "query"
	case PlanScan:
		return "scan"
	}
	return "unspecified"
}

type QueryPlan struct {
	Kind      QueryPlanKind
	BatchKeys []core.FilterValue
}

func (a *DynamoDBAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_query_foreign_connection")
	}
	if dc.closed.Load() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "dynamodb_query_connection_closed")
	}
	if q.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_query_target_empty")
	}
	if !tableAllowed(a.cfg.Tables, q.Target) {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_query_unknown_table")
	}
	ks, ok := a.cfg.KeySchemas[q.Target]
	if !ok || ks.PKName == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_query_key_schema_missing")
	}

	// Gate before any SDK I/O; the row filter is applied to fetched items so routing is unchanged.
	d, gateErr := a.runGate(ctx, policy.VerbRead, q.Target, q.Projection, policy.FilterKeys(q.Filter.Root))
	if gateErr != nil {
		return core.Result{}, gateErr
	}
	rf := d.RowFilter

	// Admission runs before WrapQuery so a cancelled ctx reports QUERY_TIMEOUT, not RATE_LIMITED.
	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	res, err := a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		plan, err := ClassifyQueryPlan(q.Filter, ks.PKName, ks.SKName, a.cfg.AllowScan)
		if err != nil {
			return core.Result{}, err
		}
		switch plan.Kind {
		case PlanGetItem:
			return a.runGetItem(ctx, dc, q, ks, rf)
		case PlanBatchGet:
			return a.runBatchGet(ctx, dc, q, ks, plan.BatchKeys, rf)
		case PlanQuery:
			return a.runQuery(ctx, dc, q, ks, rf)
		case PlanScan:
			return a.runScan(ctx, dc, q, rf)
		}
		return core.Result{}, core.New(core.INTERNAL_ERROR, "dynamodb_query_plan_unknown")
	})
	if err == nil && len(d.RedactColumns) > 0 {
		res = res.WithRedaction(d.RedactColumns)
	}
	return res, err
}

// countItems counts the items a mandated row filter admits (all of them when none is mandated).
func countItems(ctx context.Context, items []Item, rf core.FilterDoc) (int64, error) {
	if rf.Root.Op == core.FilterOpUnspecified {
		return int64(len(items)), nil
	}
	var n int64
	for _, it := range items {
		m := itemToMap(it)
		cols := make([]string, 0, len(m))
		vals := make([]any, 0, len(m))
		for k, v := range m {
			cols = append(cols, k)
			vals = append(vals, v)
		}
		ok, err := base.RowMatches(ctx, rf, cols, vals)
		if err != nil {
			return 0, err
		}
		if ok {
			n++
		}
	}
	return n, nil
}

func tableAllowed(allow []string, target string) bool {
	for _, name := range allow {
		if name == target {
			return true
		}
	}
	return false
}

func ClassifyQueryPlan(filter core.FilterDoc, pkName, skName string, allowScan bool) (QueryPlan, error) {
	root := filter.Root

	if root.Op == core.FilterOpUnspecified {
		return scanOrReject(allowScan)
	}

	if root.Op == core.FilterOpIn && root.Field == pkName && len(root.Values) > 0 {
		return QueryPlan{Kind: PlanBatchGet, BatchKeys: root.Values}, nil
	}

	// Eq on PK alone in a composite-key table routes to Query.
	if root.Op == core.FilterOpEq && root.Field == pkName {
		if skName == "" {
			return QueryPlan{Kind: PlanGetItem}, nil
		}
		return QueryPlan{Kind: PlanQuery}, nil
	}

	if root.Op == core.FilterOpAnd && len(root.Children) == 2 {
		if isEqOnField(root.Children[0], pkName) && isEqOnField(root.Children[1], skName) ||
			isEqOnField(root.Children[1], pkName) && isEqOnField(root.Children[0], skName) {
			return QueryPlan{Kind: PlanGetItem}, nil
		}
		if pkOnly2(root.Children, pkName) {
			return QueryPlan{Kind: PlanQuery}, nil
		}
	}

	if filterReferencesPK(root, pkName) {
		return QueryPlan{Kind: PlanQuery}, nil
	}

	return scanOrReject(allowScan)
}

func scanOrReject(allowScan bool) (QueryPlan, error) {
	if allowScan {
		return QueryPlan{Kind: PlanScan}, nil
	}
	return QueryPlan{}, core.New(core.FEATURE_DISABLED, "dynamodb_scan_not_allowed")
}

func isEqOnField(n core.FilterNode, field string) bool {
	return n.Op == core.FilterOpEq && n.Field == field && len(n.Values) == 1
}

func pkOnly2(children []core.FilterNode, pkName string) bool {
	return (children[0].Op == core.FilterOpEq && children[0].Field == pkName) ||
		(children[1].Op == core.FilterOpEq && children[1].Field == pkName)
}

// Walks nested filters so a deep PK reference routes to Query, where exprbuild
// rejects unsupported shapes precisely, instead of falling through to Scan.
func filterReferencesPK(n core.FilterNode, pkName string) bool {
	if n.Field == pkName {
		return true
	}
	for _, child := range n.Children {
		if filterReferencesPK(child, pkName) {
			return true
		}
	}
	return false
}

// A missing item returns RowCount=0, not an error.
func (a *DynamoDBAdapter) runGetItem(ctx context.Context, dc *dynamoConnection, q core.Query, ks KeySchema, rf core.FilterDoc) (core.Result, error) {
	key, err := BuildKey(q.Filter, ks.PKName, ks.SKName)
	if err != nil {
		return core.Result{}, err
	}
	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.GetItem(armedCtx, GetItemInput{TableName: q.Target, Key: key})
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		return core.Result{}, a.errs.Wrap(err)
	}
	a.poison.Reset()
	a.capacity.Report(ctx, out.ConsumedCapacity)
	var items []Item
	if out.Item != nil {
		items = []Item{out.Item}
	}
	rowCount, err := countItems(ctx, items, rf)
	if err != nil {
		return core.Result{}, err
	}
	return a.buildResult(q, rowCount, "", false), nil
}

func (a *DynamoDBAdapter) runBatchGet(ctx context.Context, dc *dynamoConnection, q core.Query, ks KeySchema, values []core.FilterValue, rf core.FilterDoc) (core.Result, error) {
	keys := make([]map[string]AttrValue, 0, len(values))
	for _, v := range values {
		attr, err := FilterValueToAttr(v)
		if err != nil {
			return core.Result{}, err
		}
		keys = append(keys, map[string]AttrValue{ks.PKName: attr})
	}

	var total int64
	pending := keys
	retries := 0
	for len(pending) > 0 {
		end := len(pending)
		if end > dynamoMaxBatchGetSize {
			end = dynamoMaxBatchGetSize
		}
		chunk := pending[:end]
		rest := pending[end:]

		armedCtx, releaseTimer := a.cancel.Arm(ctx)
		out, err := dc.client.BatchGetItem(armedCtx, BatchGetItemInput{
			RequestItems: map[string][]map[string]AttrValue{q.Target: chunk},
		})
		releaseTimer()
		if err != nil {
			if a.poison.Observe(err) {
				a.markClientPoisoned()
			}
			return core.Result{}, a.errs.Wrap(err)
		}
		a.poison.Reset()
		for i := range out.ConsumedCapacity {
			a.capacity.Report(ctx, &out.ConsumedCapacity[i])
		}

		if items, ok := out.Responses[q.Target]; ok {
			n, cerr := countItems(ctx, items, rf)
			if cerr != nil {
				return core.Result{}, cerr
			}
			total += n
		}

		var nextPending []map[string]AttrValue
		if unp, ok := out.UnprocessedKeys[q.Target]; ok && len(unp) > 0 {
			retries++
			if retries > dynamoUnprocessedRetryBudget {
				// Persistent unprocessed keys surface as a transient source error so the dispatcher retries.
				return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "dynamodb_batchget_unprocessed_retry_exhausted")
			}
			nextPending = append(nextPending, unp...)
		}
		nextPending = append(nextPending, rest...)
		pending = nextPending
	}

	return a.buildResult(q, total, "", false), nil
}

func (a *DynamoDBAdapter) runQuery(ctx context.Context, dc *dynamoConnection, q core.Query, ks KeySchema, rf core.FilterDoc) (core.Result, error) {
	keyExpr, keyNames, keyValues, err := BuildKeyCondition(q.Filter, ks.PKName, ks.SKName)
	if err != nil {
		return core.Result{}, err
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
			return core.Result{}, cursorErr
		}
		in.ExclusiveStartKey = start
	}

	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.Query(armedCtx, in)
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		return core.Result{}, a.errs.Wrap(err)
	}
	a.poison.Reset()
	a.capacity.Report(ctx, out.ConsumedCapacity)

	cursor := ""
	hasMore := false
	if len(out.LastEvaluatedKey) > 0 {
		// An empty cursor means end of results; encoding {} would claim more pages.
		encoded, eerr := encodeCursor(out.LastEvaluatedKey)
		if eerr != nil {
			return core.Result{}, eerr
		}
		cursor = encoded
		hasMore = true
	}

	n, err := countItems(ctx, out.Items, rf)
	if err != nil {
		return core.Result{}, err
	}
	return a.buildResult(q, n, cursor, hasMore), nil
}

func (a *DynamoDBAdapter) runScan(ctx context.Context, dc *dynamoConnection, q core.Query, rf core.FilterDoc) (core.Result, error) {
	in := ScanInput{
		TableName: q.Target,
		Limit:     int32(q.Limit),
	}

	if q.Filter.Root.Op != core.FilterOpUnspecified {
		expr, names, values, err := BuildFilterExpression(q.Filter)
		if err != nil {
			return core.Result{}, err
		}
		in.FilterExpression = expr
		in.ExpressionAttributeNames = names
		in.ExpressionAttributeValues = values
	}

	if q.Cursor != "" {
		start, cursorErr := decodeCursor(q.Cursor)
		if cursorErr != nil {
			return core.Result{}, cursorErr
		}
		in.ExclusiveStartKey = start
	}

	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.Scan(armedCtx, in)
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		return core.Result{}, a.errs.Wrap(err)
	}
	a.poison.Reset()
	a.capacity.Report(ctx, out.ConsumedCapacity)

	cursor := ""
	hasMore := false
	if len(out.LastEvaluatedKey) > 0 {
		encoded, eerr := encodeCursor(out.LastEvaluatedKey)
		if eerr != nil {
			return core.Result{}, eerr
		}
		cursor = encoded
		hasMore = true
	}

	n, err := countItems(ctx, out.Items, rf)
	if err != nil {
		return core.Result{}, err
	}
	return a.buildResult(q, n, cursor, hasMore), nil
}

func (a *DynamoDBAdapter) buildResult(q core.Query, rowCount int64, cursor string, hasMore bool) core.Result {
	return core.Result{
		ResultID:       "dynamo-result-" + strconv.FormatInt(rowCount, 10),
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
		Cursor:         cursor,
		Truncated:      hasMore, // Result has no HasMore; Truncated doubles as "more pages remain".
		Consistency:    q.Consistency,
	}
}

func encodeCursor(key map[string]AttrValue) (string, error) {
	raw, err := json.Marshal(key)
	if err != nil {
		return "", core.Wrap(core.INTERNAL_ERROR, fmt.Errorf("dynamodb_cursor_encode: %w", err))
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

func decodeCursor(s string) (map[string]AttrValue, error) {
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_query_invalid_cursor")
	}
	var out map[string]AttrValue
	if jerr := json.Unmarshal(raw, &out); jerr != nil {
		return nil, core.New(core.INVALID_QUERY, "dynamodb_query_invalid_cursor")
	}
	return out, nil
}
