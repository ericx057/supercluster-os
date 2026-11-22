package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type queryFixture struct {
	adapter *MongoDBAdapter
	driver  *fakeDriver
	db      *fakeDatabase
	coll    *fakeCollection
	conn    core.Connection
}

func newQueryFixture(t *testing.T, opts ...string) *queryFixture {
	t.Helper()
	drv := &fakeDriver{}
	a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	allowScan := "false"
	for _, o := range opts {
		if o == "allow_scan" {
			allowScan = "true"
		}
	}
	cfgOptions := map[string]string{
		"host":              "127.0.0.1",
		"database":          "appdb",
		"statement_timeout": "20s",
		"allow_scan":        allowScan,
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:   "t",
		SourceID: "s",
		Options:  cfgOptions,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if drv.client == nil {
		t.Fatal("fake driver did not record a client")
	}
	db := drv.client.Database("appdb").(*fakeDatabase)
	coll := db.Collection("orders").(*fakeCollection)
	return &queryFixture{
		adapter: a,
		driver:  drv,
		db:      db,
		coll:    coll,
		conn:    conn,
	}
}

type queryNoopObserver struct{}

func (queryNoopObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (queryNoopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (queryNoopObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}

type queryNoopSandbox struct{}

func (queryNoopSandbox) Run(ctx context.Context, _ base.Budget, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

func makeSimpleEqQuery(target string, field string, val core.FilterValue) core.Query {
	return core.Query{
		Source:    "s",
		Operation: core.OperationSelect,
		Target:    target,
		Filter: core.FilterDoc{
			Root: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  field,
				Values: []core.FilterValue{val},
			},
		},
		Deadline:    0,
		Consistency: core.ConsistencyStrong,
	}
}

func TestMongoDBAdapter_Query_HappyPath_ReturnsResultMetadata(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	fx.coll.Seed(map[string]any{"id": 1}, map[string]any{"id": 2})

	got, err := fx.adapter.Query(context.Background(), fx.conn, makeSimpleEqQuery("orders", "tenant", core.NewStringFilterValue("acme")))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if got.AdapterID != "mongodb" {
		t.Errorf("AdapterID = %q, want mongodb", got.AdapterID)
	}
	if got.RowCount != 2 {
		t.Errorf("RowCount = %d, want 2", got.RowCount)
	}
	if got.Truncated {
		t.Error("Truncated must be false on a small result set")
	}
	if got.Consistency != core.ConsistencyStrong {
		t.Errorf("Consistency = %v, want Strong (propagated from Query)", got.Consistency)
	}
}

func TestMongoDBAdapter_Query_AppliesStatementTimeoutMaxTimeMS(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	_, err := fx.adapter.Query(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	tape := fx.db.Tape()
	if len(tape) != 1 || tape[0].Kind != "Find" {
		t.Fatalf("expected one Find op, got %+v", tape)
	}
	if tape[0].FindOpts.MaxTime != 20*time.Second {
		t.Errorf("MaxTime = %v, want 20s (StatementTimeout)", tape[0].FindOpts.MaxTime)
	}
}

func TestMongoDBAdapter_Query_DeadlineShorterThanStatementTimeoutWins(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.Deadline = 250 * time.Millisecond
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	tape := fx.db.Tape()
	if tape[0].FindOpts.MaxTime != 250*time.Millisecond {
		t.Errorf("MaxTime = %v, want 250ms (Deadline shorter than StatementTimeout)", tape[0].FindOpts.MaxTime)
	}
}

func TestMongoDBAdapter_Query_FilterTranslatedToBSON(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	_, err := fx.adapter.Query(context.Background(), fx.conn, makeSimpleEqQuery("orders", "tenant", core.NewStringFilterValue("acme")))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	tape := fx.db.Tape()
	if got := tape[0].Filter["tenant"]; got != "acme" {
		t.Errorf("Filter[tenant] = %v, want %q (FilterDoc translated to BSON eq)", got, "acme")
	}
}

func TestMongoDBAdapter_Query_ProjectionTranslated(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.Projection = []string{"id", "amount"}
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	tape := fx.db.Tape()
	proj := tape[0].FindOpts.Projection
	if len(proj) != 2 || proj["id"] != 1 || proj["amount"] != 1 {
		t.Errorf("Projection = %v, want {id:1, amount:1}", proj)
	}
}

func TestMongoDBAdapter_Query_SortTranslated(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.OrderBy = []core.SortClause{
		{Field: "ts", Direction: core.SortDesc},
		{Field: "id", Direction: core.SortAsc},
	}
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	tape := fx.db.Tape()
	sort := tape[0].FindOpts.Sort
	if sort["ts"] != -1 || sort["id"] != 1 {
		t.Errorf("Sort = %v, want {ts:-1, id:1}", sort)
	}
}

func TestMongoDBAdapter_Query_SkipAndLimitTranslated(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.Offset = 10
	q.Limit = 25
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	tape := fx.db.Tape()
	if tape[0].FindOpts.Skip != 10 || tape[0].FindOpts.Limit != 25 {
		t.Errorf("Skip/Limit = %d/%d, want 10/25", tape[0].FindOpts.Skip, tape[0].FindOpts.Limit)
	}
}

func TestMongoDBAdapter_Query_ScanWithoutPolicyDenied(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.Operation = core.OperationScan
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err == nil {
		t.Fatal("Scan without allow_scan must be denied")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Errorf("want PERMISSION_DENIED, got %v", err)
	}
}

func TestMongoDBAdapter_Query_ScanWithPolicyAllowed(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "allow_scan")
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.Operation = core.OperationScan
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Scan with allow_scan=true: %v", err)
	}
}

func TestMongoDBAdapter_Query_ForbiddenFieldPrefix_RejectedAsInvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("orders", "$where", core.NewStringFilterValue("function(){return true}"))
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err == nil {
		t.Fatal("$where field prefix must be rejected")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestMongoDBAdapter_Query_WrongConnectionType_InternalError(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	_, err := fx.adapter.Query(context.Background(), wrongConn{}, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err == nil {
		t.Fatal("wrong Connection type must surface INTERNAL_ERROR")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("want INTERNAL_ERROR, got %v", err)
	}
}

func TestMongoDBAdapter_Query_DriverFindError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	fx.coll.FindErr = &mongoCodedErr{code: 50, msg: "ServerSelectionTimeout"}
	_, err := fx.adapter.Query(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err == nil {
		t.Fatal("expected driver error to surface")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}

	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("want QUERY_TIMEOUT, got %v", ce.Code)
	}
}

func TestMongoDBAdapter_Query_TargetEmpty_InvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	q := makeSimpleEqQuery("", "x", core.NewStringFilterValue("y"))
	_, err := fx.adapter.Query(context.Background(), fx.conn, q)
	if err == nil {
		t.Fatal("empty Target must be rejected")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

type wrongConn struct{}

func (wrongConn) ID() string   { return "wrong" }
func (wrongConn) Close() error { return nil }
