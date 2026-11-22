package dynamodb_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

type wrapperDriver struct {
	inner *dyn.FakeDriver

	mu      sync.Mutex
	clients []*wrapperClient
}

func newWrapperDriver() *wrapperDriver { return &wrapperDriver{inner: dyn.NewFakeDriver()} }

func (d *wrapperDriver) RegisterTable(td dyn.TableDescription) { d.inner.RegisterTable(td) }

func (d *wrapperDriver) Open(ctx context.Context, cfg dyn.DynamoConfig) (dyn.Client, error) {
	c, err := d.inner.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	wc := &wrapperClient{inner: c.(*dyn.FakeClient)}
	d.mu.Lock()
	d.clients = append(d.clients, wc)
	d.mu.Unlock()
	return wc, nil
}

func (d *wrapperDriver) lastClient(t *testing.T) *wrapperClient {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.clients) == 0 {
		t.Fatal("no client dialled")
	}
	return d.clients[len(d.clients)-1]
}

type wrapperClient struct {
	inner *dyn.FakeClient

	mu             sync.RWMutex
	batchGetHook   func(ctx context.Context, in dyn.BatchGetItemInput) (dyn.BatchGetItemOutput, error)
	queryHook      func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error)
	getItemHook    func(ctx context.Context, in dyn.GetItemInput) (dyn.GetItemOutput, error)
	putItemHook    func(ctx context.Context, in dyn.PutItemInput) (dyn.PutItemOutput, error)
	updateItemHook func(ctx context.Context, in dyn.UpdateItemInput) (dyn.UpdateItemOutput, error)
	deleteItemHook func(ctx context.Context, in dyn.DeleteItemInput) (dyn.DeleteItemOutput, error)
}

func (c *wrapperClient) setBatchGetHook(fn func(ctx context.Context, in dyn.BatchGetItemInput) (dyn.BatchGetItemOutput, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batchGetHook = fn
}

func (c *wrapperClient) setQueryHook(fn func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queryHook = fn
}

func (c *wrapperClient) setGetItemHook(fn func(ctx context.Context, in dyn.GetItemInput) (dyn.GetItemOutput, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getItemHook = fn
}

func (c *wrapperClient) GetItem(ctx context.Context, in dyn.GetItemInput) (dyn.GetItemOutput, error) {
	c.mu.RLock()
	h := c.getItemHook
	c.mu.RUnlock()
	if h != nil {
		return h(ctx, in)
	}
	return c.inner.GetItem(ctx, in)
}

func (c *wrapperClient) BatchGetItem(ctx context.Context, in dyn.BatchGetItemInput) (dyn.BatchGetItemOutput, error) {
	c.mu.RLock()
	h := c.batchGetHook
	c.mu.RUnlock()
	if h != nil {
		return h(ctx, in)
	}
	return c.inner.BatchGetItem(ctx, in)
}

func (c *wrapperClient) Query(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
	c.mu.RLock()
	h := c.queryHook
	c.mu.RUnlock()
	if h != nil {
		return h(ctx, in)
	}
	return c.inner.Query(ctx, in)
}

func (c *wrapperClient) Scan(ctx context.Context, in dyn.ScanInput) (dyn.ScanOutput, error) {
	return c.inner.Scan(ctx, in)
}

func (c *wrapperClient) PutItem(ctx context.Context, in dyn.PutItemInput) (dyn.PutItemOutput, error) {
	c.mu.RLock()
	h := c.putItemHook
	c.mu.RUnlock()
	if h != nil {
		return h(ctx, in)
	}
	return c.inner.PutItem(ctx, in)
}

func (c *wrapperClient) UpdateItem(ctx context.Context, in dyn.UpdateItemInput) (dyn.UpdateItemOutput, error) {
	c.mu.RLock()
	h := c.updateItemHook
	c.mu.RUnlock()
	if h != nil {
		return h(ctx, in)
	}
	return c.inner.UpdateItem(ctx, in)
}

func (c *wrapperClient) DeleteItem(ctx context.Context, in dyn.DeleteItemInput) (dyn.DeleteItemOutput, error) {
	c.mu.RLock()
	h := c.deleteItemHook
	c.mu.RUnlock()
	if h != nil {
		return h(ctx, in)
	}
	return c.inner.DeleteItem(ctx, in)
}

func (c *wrapperClient) setPutItemHook(fn func(ctx context.Context, in dyn.PutItemInput) (dyn.PutItemOutput, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putItemHook = fn
}

func (c *wrapperClient) setUpdateItemHook(fn func(ctx context.Context, in dyn.UpdateItemInput) (dyn.UpdateItemOutput, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateItemHook = fn
}

func (c *wrapperClient) setDeleteItemHook(fn func(ctx context.Context, in dyn.DeleteItemInput) (dyn.DeleteItemOutput, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteItemHook = fn
}
func (c *wrapperClient) TransactWriteItems(ctx context.Context, in dyn.TransactWriteItemsInput) (dyn.TransactWriteItemsOutput, error) {
	return c.inner.TransactWriteItems(ctx, in)
}
func (c *wrapperClient) DescribeTable(ctx context.Context, in dyn.DescribeTableInput) (dyn.DescribeTableOutput, error) {
	return c.inner.DescribeTable(ctx, in)
}
func (c *wrapperClient) Close() error { return c.inner.Close() }

type queryFixture struct {
	a    *dyn.DynamoDBAdapter
	drv  *wrapperDriver
	conn core.Connection
}

func newQueryFixture(t *testing.T, pkName, skName string, allowScan bool, adapterOpts ...dyn.AdapterOption) *queryFixture {
	t.Helper()
	drv := newWrapperDriver()
	td := dyn.TableDescription{
		TableName:   "Orders",
		TableStatus: "ACTIVE",
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: pkName, KeyType: "HASH"},
		},
	}
	if skName != "" {
		td.KeySchema = append(td.KeySchema, dyn.KeySchemaElement{AttributeName: skName, KeyType: "RANGE"})
	}
	drv.RegisterTable(td)

	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{}, adapterOpts...)
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}

	opts := map[string]string{
		"region":    "us-east-1",
		"tables":    "Orders",
		"pk_Orders": pkName,
	}
	if skName != "" {
		opts["sk_Orders"] = skName
	}
	if allowScan {
		opts["allow_scan"] = "true"
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options:   opts,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return &queryFixture{a: a, drv: drv, conn: conn}
}

func qeq(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{v}}
}

func qand(children ...core.FilterNode) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpAnd, Children: children}
}

func qin(field string, values ...core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpIn, Field: field, Values: values}
}

func qbetween(field string, lo, hi core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpBetween, Field: field, Values: []core.FilterValue{lo, hi}}
}

func makeQuery(target string, root core.FilterNode) core.Query {
	return core.Query{
		Source:      "s1",
		Operation:   core.OperationSelect,
		Target:      target,
		Filter:      core.FilterDoc{Root: root},
		Consistency: core.ConsistencyStrong,
	}
}

func seed(t *testing.T, c *wrapperClient, tableName string, item dyn.Item) {
	t.Helper()
	_, err := c.inner.PutItem(context.Background(), dyn.PutItemInput{TableName: tableName, Item: item})
	if err != nil {
		t.Fatalf("seed PutItem: %v", err)
	}
}

func attrSV(s string) dyn.AttrValue { cp := s; return dyn.AttrValue{S: &cp} }
func attrNV(n string) dyn.AttrValue { cp := n; return dyn.AttrValue{N: &cp} }

func TestClassifyQueryPlan_RoutingRules(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		filter    core.FilterNode
		pkName    string
		skName    string
		allowScan bool
		wantKind  dyn.QueryPlanKind
		wantToken string
	}{
		{
			name:     "hash_only_eq_pk_routes_GetItem",
			filter:   qeq("id", core.NewStringFilterValue("k1")),
			pkName:   "id",
			wantKind: dyn.PlanGetItem,
		},
		{
			name:     "composite_eq_pk_and_sk_routes_GetItem",
			filter:   qand(qeq("id", core.NewStringFilterValue("k1")), qeq("ts", core.NewStringFilterValue("v1"))),
			pkName:   "id",
			skName:   "ts",
			wantKind: dyn.PlanGetItem,
		},
		{
			name:     "in_on_pk_routes_BatchGet",
			filter:   qin("id", core.NewStringFilterValue("k1"), core.NewStringFilterValue("k2")),
			pkName:   "id",
			wantKind: dyn.PlanBatchGet,
		},
		{
			name:     "pk_eq_with_sk_range_routes_Query",
			filter:   qand(qeq("id", core.NewStringFilterValue("k1")), qbetween("ts", core.NewInt64FilterValue(10), core.NewInt64FilterValue(20))),
			pkName:   "id",
			skName:   "ts",
			wantKind: dyn.PlanQuery,
		},
		{
			name:      "no_pk_reference_rejects_when_scan_disabled",
			filter:    qeq("status", core.NewStringFilterValue("paid")),
			pkName:    "id",
			allowScan: false,
			wantToken: "dynamodb_scan_not_allowed",
		},
		{
			name:      "no_pk_reference_routes_Scan_when_allowed",
			filter:    qeq("status", core.NewStringFilterValue("paid")),
			pkName:    "id",
			allowScan: true,
			wantKind:  dyn.PlanScan,
		},
		{
			name:      "empty_filter_rejects_when_scan_disabled",
			filter:    core.FilterNode{},
			pkName:    "id",
			allowScan: false,
			wantToken: "dynamodb_scan_not_allowed",
		},
		{
			name:      "empty_filter_routes_Scan_when_allowed",
			filter:    core.FilterNode{},
			pkName:    "id",
			allowScan: true,
			wantKind:  dyn.PlanScan,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan, err := dyn.ClassifyQueryPlan(core.FilterDoc{Root: tc.filter}, tc.pkName, tc.skName, tc.allowScan)
			if tc.wantToken != "" {
				assertCoreCode(t, err, core.FEATURE_DISABLED, tc.wantToken)
				return
			}
			if err != nil {
				t.Fatalf("classify: unexpected error: %v", err)
			}
			if plan.Kind != tc.wantKind {
				t.Errorf("Kind = %v, want %v", plan.Kind, tc.wantKind)
			}
		})
	}
}

func TestQuery_GetItem_HashOnly_EqOnPK(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	seed(t, fx.drv.lastClient(t), "Orders", dyn.Item{"id": attrSV("k1"), "v": attrSV("hi")})

	res, err := fx.a.Query(context.Background(), fx.conn, makeQuery("Orders", qeq("id", core.NewStringFilterValue("k1"))))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
	if res.AdapterID != core.AdapterID("dynamodb") {
		t.Errorf("AdapterID = %q, want dynamodb", res.AdapterID)
	}
}

func TestQuery_GetItem_Composite_EqOnPKAndSK(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	seed(t, fx.drv.lastClient(t), "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrSV("b"), "v": attrSV("hi")})

	q := makeQuery("Orders", qand(qeq("pk", core.NewStringFilterValue("a")), qeq("sk", core.NewStringFilterValue("b"))))
	res, err := fx.a.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
}

func TestQuery_GetItem_NotFound_ReturnsEmptyResult(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)

	res, err := fx.a.Query(context.Background(), fx.conn, makeQuery("Orders", qeq("id", core.NewStringFilterValue("missing"))))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 0 {
		t.Errorf("RowCount = %d, want 0", res.RowCount)
	}
}

func TestQuery_BatchGet_InOnPK_ChunksAt100(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	wc := fx.drv.lastClient(t)
	for i := 0; i < 250; i++ {
		seed(t, wc, "Orders", dyn.Item{"id": attrSV("k" + strconv.Itoa(i))})
	}

	calls := 0
	sizes := []int{}
	wc.setBatchGetHook(func(ctx context.Context, in dyn.BatchGetItemInput) (dyn.BatchGetItemOutput, error) {
		calls++
		for _, keys := range in.RequestItems {
			sizes = append(sizes, len(keys))
		}
		return wc.inner.BatchGetItem(ctx, in)
	})

	vals := make([]core.FilterValue, 0, 250)
	for i := 0; i < 250; i++ {
		vals = append(vals, core.NewStringFilterValue("k"+strconv.Itoa(i)))
	}
	q := makeQuery("Orders", qin("id", vals...))

	res, err := fx.a.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 250 {
		t.Errorf("RowCount = %d, want 250", res.RowCount)
	}
	if calls != 3 {
		t.Errorf("BatchGetItem calls = %d, want 3", calls)
	}
	if len(sizes) != 3 || sizes[0] != 100 || sizes[1] != 100 || sizes[2] != 50 {
		t.Errorf("chunk sizes = %v, want [100,100,50]", sizes)
	}
}

func TestQuery_BatchGet_UnprocessedKeysRetried(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	wc := fx.drv.lastClient(t)
	for _, k := range []string{"a", "b", "c"} {
		seed(t, wc, "Orders", dyn.Item{"id": attrSV(k)})
	}

	calls := 0
	wc.setBatchGetHook(func(ctx context.Context, in dyn.BatchGetItemInput) (dyn.BatchGetItemOutput, error) {
		calls++
		if calls == 1 {
			processed := map[string][]dyn.Item{}
			unprocessed := map[string][]map[string]dyn.AttrValue{}
			for table, keys := range in.RequestItems {
				if len(keys) > 0 {
					processed[table] = []dyn.Item{dyn.Item(keys[0])}
					unprocessed[table] = keys[1:]
				}
			}
			return dyn.BatchGetItemOutput{Responses: processed, UnprocessedKeys: unprocessed}, nil
		}
		return wc.inner.BatchGetItem(ctx, in)
	})

	q := makeQuery("Orders", qin("id",
		core.NewStringFilterValue("a"),
		core.NewStringFilterValue("b"),
		core.NewStringFilterValue("c"),
	))
	res, err := fx.a.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 3 {
		t.Errorf("RowCount = %d, want 3 (all keys eventually processed)", res.RowCount)
	}
	if calls < 2 {
		t.Errorf("calls = %d, want >= 2 (retry unprocessed)", calls)
	}
}

func TestQuery_Query_PKEqAndSKBetween(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	for i := 10; i <= 30; i++ {
		seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV(strconv.Itoa(i))})
	}

	var captured dyn.QueryInput
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		captured = in
		return wc.inner.Query(ctx, in)
	})

	q := makeQuery("Orders", qand(
		qeq("pk", core.NewStringFilterValue("a")),
		qbetween("sk", core.NewInt64FilterValue(15), core.NewInt64FilterValue(25)),
	))
	if _, err := fx.a.Query(context.Background(), fx.conn, q); err != nil {
		t.Fatalf("Query: %v", err)
	}
	if captured.TableName != "Orders" {
		t.Errorf("TableName = %q, want Orders", captured.TableName)
	}
	if captured.KeyConditionExpression == "" {
		t.Errorf("KeyConditionExpression empty; want parameterised expression with BETWEEN")
	}
	if len(captured.ExpressionAttributeNames) < 2 {
		t.Errorf("ExpressionAttributeNames = %v, want >=2 entries", captured.ExpressionAttributeNames)
	}
}

func TestQuery_Query_PaginationTransparent_WithLimit(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	for i := 0; i < 20; i++ {
		seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV(strconv.Itoa(i))})
	}

	q := makeQuery("Orders", qand(
		qeq("pk", core.NewStringFilterValue("a")),
		qbetween("sk", core.NewInt64FilterValue(0), core.NewInt64FilterValue(100)),
	))
	q.Limit = 5

	res, err := fx.a.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.Cursor != "" {
		t.Errorf("Cursor = %q, want empty (limit satisfied within page)", res.Cursor)
	}
	if res.Truncated {
		t.Errorf("Truncated true; want false (limit honoured exactly)")
	}
}

func TestQuery_Query_ContinuationToken_RoundTrip(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	for i := 0; i < 5; i++ {
		seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV(strconv.Itoa(i))})
	}

	calls := 0
	var seenStart map[string]dyn.AttrValue
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		calls++
		if calls == 1 {
			out, _ := wc.inner.Query(ctx, in)
			out.LastEvaluatedKey = map[string]dyn.AttrValue{
				"pk": attrSV("a"),
				"sk": attrNV("99"),
			}
			return out, nil
		}
		seenStart = in.ExclusiveStartKey
		return wc.inner.Query(ctx, in)
	})

	q := makeQuery("Orders", qand(
		qeq("pk", core.NewStringFilterValue("a")),
		qbetween("sk", core.NewInt64FilterValue(0), core.NewInt64FilterValue(100)),
	))
	res1, err := fx.a.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query #1: %v", err)
	}
	if res1.Cursor == "" {
		t.Fatal("Cursor empty after first page; want base64 token")
	}
	dec, derr := base64.StdEncoding.DecodeString(res1.Cursor)
	if derr != nil {
		t.Fatalf("Cursor not base64: %v", derr)
	}
	var probe map[string]dyn.AttrValue
	if jerr := json.Unmarshal(dec, &probe); jerr != nil {
		t.Fatalf("decoded cursor not JSON: %v", jerr)
	}

	q.Cursor = res1.Cursor
	if _, err = fx.a.Query(context.Background(), fx.conn, q); err != nil {
		t.Fatalf("Query #2: %v", err)
	}
	if seenStart == nil {
		t.Fatal("second call did not receive ExclusiveStartKey")
	}
	if seenStart["sk"].N == nil || *seenStart["sk"].N != "99" {
		t.Errorf("ExclusiveStartKey[sk] = %v, want N=99", seenStart["sk"])
	}
}

func TestQuery_Query_InvalidCursor_Rejected(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	q := makeQuery("Orders", qand(
		qeq("pk", core.NewStringFilterValue("a")),
		qbetween("sk", core.NewInt64FilterValue(0), core.NewInt64FilterValue(100)),
	))
	q.Cursor = "!!!not-base64!!!"

	_, err := fx.a.Query(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_query_invalid_cursor")
}

func TestQuery_Scan_RejectedWhenAllowScanFalse(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	q := makeQuery("Orders", core.FilterNode{})
	_, err := fx.a.Query(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.FEATURE_DISABLED, "dynamodb_scan_not_allowed")
}

func TestQuery_Scan_PermittedWhenAllowScanTrue(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", true)
	wc := fx.drv.lastClient(t)
	seed(t, wc, "Orders", dyn.Item{"id": attrSV("a")})
	seed(t, wc, "Orders", dyn.Item{"id": attrSV("b")})

	q := makeQuery("Orders", core.FilterNode{})
	res, err := fx.a.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query (allow_scan): %v", err)
	}
	if res.RowCount != 2 {
		t.Errorf("RowCount = %d, want 2", res.RowCount)
	}
}

func TestQuery_UnknownTable_Rejects(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	q := makeQuery("Strangers", qeq("id", core.NewStringFilterValue("x")))
	_, err := fx.a.Query(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_query_unknown_table")
}

func TestQuery_MissingKeySchema_Rejects(t *testing.T) {
	t.Parallel()
	drv := newWrapperDriver()
	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{})
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:   "t1",
		SourceID: "s1",
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "Orders",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	q := makeQuery("Orders", qeq("id", core.NewStringFilterValue("x")))
	_, err = a.Query(context.Background(), conn, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_query_key_schema_missing")
}

func TestQuery_ForeignConnection_Rejects(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	q := makeQuery("Orders", qeq("id", core.NewStringFilterValue("x")))
	_, err := fx.a.Query(context.Background(), &foreignConn{}, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_query_foreign_connection")
}

func TestQuery_TargetEmpty_Rejects(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	q := makeQuery("", qeq("id", core.NewStringFilterValue("x")))
	_, err := fx.a.Query(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_query_target_empty")
}

func TestQuery_ThrottleSurfacesAsRateLimited(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	wc := fx.drv.lastClient(t)
	wc.inner.InjectNextError(dyn.NewAWSAPIErr("ThrottlingException", "rate exceeded", 0))

	_, err := fx.a.Query(context.Background(), fx.conn, makeQuery("Orders", qeq("id", core.NewStringFilterValue("k1"))))
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.RATE_LIMITED {
		t.Errorf("Code = %v, want RATE_LIMITED", cerr.Code)
	}
}

func TestQuery_CtxCanceled_SurfacesAsQueryTimeout(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "id", "", false)
	wc := fx.drv.lastClient(t)
	wc.setGetItemHook(func(ctx context.Context, in dyn.GetItemInput) (dyn.GetItemOutput, error) {
		return dyn.GetItemOutput{}, context.DeadlineExceeded
	})

	_, err := fx.a.Query(context.Background(), fx.conn, makeQuery("Orders", qeq("id", core.NewStringFilterValue("k1"))))
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.QUERY_TIMEOUT {
		t.Errorf("Code = %v, want QUERY_TIMEOUT", cerr.Code)
	}
}

func assertCoreCode(t *testing.T, err error, wantCode core.ErrorCode, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want error %v / %q, got nil", wantCode, wantToken)
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != wantCode {
		t.Errorf("Code = %v, want %v (msg=%q)", cerr.Code, wantCode, cerr.Message)
	}
	if cerr.Message != wantToken {
		t.Errorf("Message = %q, want %q", cerr.Message, wantToken)
	}
}
