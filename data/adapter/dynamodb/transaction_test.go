package dynamodb_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

type txCountingDriver struct {
	inner *dyn.FakeDriver

	mu      sync.Mutex
	clients []*txCountingClient
}

func newTxCountingDriver() *txCountingDriver {
	return &txCountingDriver{inner: dyn.NewFakeDriver()}
}

func (d *txCountingDriver) RegisterTable(td dyn.TableDescription) {
	d.inner.RegisterTable(td)
}

func (d *txCountingDriver) Open(ctx context.Context, cfg dyn.DynamoConfig) (dyn.Client, error) {
	c, err := d.inner.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	tc := &txCountingClient{inner: c.(*dyn.FakeClient)}
	d.mu.Lock()
	d.clients = append(d.clients, tc)
	d.mu.Unlock()
	return tc, nil
}

func (d *txCountingDriver) lastClient(t *testing.T) *txCountingClient {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.clients) == 0 {
		t.Fatal("no client dialled")
	}
	return d.clients[len(d.clients)-1]
}

type txCountingClient struct {
	inner *dyn.FakeClient

	txCount   atomic.Int64
	mu        sync.Mutex
	lastTxIn  dyn.TransactWriteItemsInput
	nextTxErr error
}

func (c *txCountingClient) setNextTxError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextTxErr = err
}

func (c *txCountingClient) GetItem(ctx context.Context, in dyn.GetItemInput) (dyn.GetItemOutput, error) {
	return c.inner.GetItem(ctx, in)
}

func (c *txCountingClient) BatchGetItem(ctx context.Context, in dyn.BatchGetItemInput) (dyn.BatchGetItemOutput, error) {
	return c.inner.BatchGetItem(ctx, in)
}

func (c *txCountingClient) Query(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
	return c.inner.Query(ctx, in)
}

func (c *txCountingClient) Scan(ctx context.Context, in dyn.ScanInput) (dyn.ScanOutput, error) {
	return c.inner.Scan(ctx, in)
}

func (c *txCountingClient) PutItem(ctx context.Context, in dyn.PutItemInput) (dyn.PutItemOutput, error) {
	return c.inner.PutItem(ctx, in)
}

func (c *txCountingClient) UpdateItem(ctx context.Context, in dyn.UpdateItemInput) (dyn.UpdateItemOutput, error) {
	return c.inner.UpdateItem(ctx, in)
}

func (c *txCountingClient) DeleteItem(ctx context.Context, in dyn.DeleteItemInput) (dyn.DeleteItemOutput, error) {
	return c.inner.DeleteItem(ctx, in)
}

func (c *txCountingClient) TransactWriteItems(ctx context.Context, in dyn.TransactWriteItemsInput) (dyn.TransactWriteItemsOutput, error) {
	c.mu.Lock()
	c.lastTxIn = in
	staged := c.nextTxErr
	c.nextTxErr = nil
	c.mu.Unlock()

	c.txCount.Add(1)

	if staged != nil {
		return dyn.TransactWriteItemsOutput{}, staged
	}
	return c.inner.TransactWriteItems(ctx, in)
}

func (c *txCountingClient) DescribeTable(ctx context.Context, in dyn.DescribeTableInput) (dyn.DescribeTableOutput, error) {
	return c.inner.DescribeTable(ctx, in)
}

func (c *txCountingClient) Close() error { return c.inner.Close() }

type txFixture struct {
	a    *dyn.DynamoDBAdapter
	drv  *txCountingDriver
	conn core.Connection
}

func newTxFixture(t *testing.T) *txFixture {
	t.Helper()
	drv := newTxCountingDriver()
	drv.RegisterTable(dyn.TableDescription{
		TableName:   "Orders",
		TableStatus: "ACTIVE",
		KeySchema:   []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})
	drv.RegisterTable(dyn.TableDescription{
		TableName:   "Audit",
		TableStatus: "ACTIVE",
		KeySchema:   []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})

	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{})
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "Orders,Audit",
			"pk_Orders": "id",
			"pk_Audit":  "id",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return &txFixture{a: a, drv: drv, conn: conn}
}

func keyEq(id string) core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  "id",
		Values: []core.FilterValue{core.NewStringFilterValue(id)},
	}}
}

func rec(id string) map[string]core.FilterValue {
	return map[string]core.FilterValue{"id": core.NewStringFilterValue(id)}
}

func recWithVal(id, val string) map[string]core.FilterValue {
	return map[string]core.FilterValue{
		"id": core.NewStringFilterValue(id),
		"v":  core.NewStringFilterValue(val),
	}
}

func asTx(t *testing.T, c core.Connection) dyn.Tx {
	t.Helper()
	tx, ok := c.(dyn.Tx)
	if !ok {
		t.Fatalf("txn connection %T does not satisfy dyn.Tx", c)
	}
	return tx
}

func TestTransaction_HappyPath_SingleTable_AllPutsCommit(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		if err := tx.Insert("Orders", rec("k1")); err != nil {
			t.Fatalf("Insert k1: %v", err)
		}
		if err := tx.Insert("Orders", rec("k2")); err != nil {
			t.Fatalf("Insert k2: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if got := tc.txCount.Load(); got != 1 {
		t.Fatalf("TransactWriteItems call count = %d, want 1", got)
	}
	if got := len(tc.lastTxIn.Items); got != 2 {
		t.Fatalf("len(Items) = %d, want 2", got)
	}
	for i, it := range tc.lastTxIn.Items {
		if it.Put == nil {
			t.Errorf("item[%d].Put is nil; want non-nil", i)
		}
		if it.Update != nil || it.Delete != nil || it.ConditionCheck != nil {
			t.Errorf("item[%d] mixes variants", i)
		}
		if it.Put != nil && it.Put.TableName != "Orders" {
			t.Errorf("item[%d].Put.TableName = %q, want Orders", i, it.Put.TableName)
		}
	}
}

func TestTransaction_MixedOps_SingleTable_Atomic(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		if err := tx.Insert("Orders", rec("k1")); err != nil {
			return err
		}
		if err := tx.Update("Orders", keyEq("k2"), recWithVal("k2", "new")); err != nil {
			return err
		}
		if err := tx.Delete("Orders", keyEq("k3")); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if got := tc.txCount.Load(); got != 1 {
		t.Fatalf("call count = %d, want 1", got)
	}
	if got := len(tc.lastTxIn.Items); got != 3 {
		t.Fatalf("len(Items) = %d, want 3", got)
	}
	if tc.lastTxIn.Items[0].Put == nil {
		t.Errorf("item[0].Put = nil; want Put")
	}
	if tc.lastTxIn.Items[1].Update == nil {
		t.Errorf("item[1].Update = nil; want Update")
	}
	if tc.lastTxIn.Items[2].Delete == nil {
		t.Errorf("item[2].Delete = nil; want Delete")
	}
}

func TestTransaction_MultiTable_Rejected(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		if err := tx.Insert("Orders", rec("k1")); err != nil {
			return err
		}
		return tx.Insert("Audit", rec("k2"))
	})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_transaction_single_table_only")
	if got := tc.txCount.Load(); got != 0 {
		t.Fatalf("TransactWriteItems call count = %d, want 0 on multi-table reject", got)
	}
}

func TestTransaction_ExceedsMaxItems_Rejected(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		for i := 0; i < 101; i++ {
			if e := tx.Insert("Orders", rec("k"+strconv.Itoa(i))); e != nil {
				return e
			}
		}
		return nil
	})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_transaction_too_many_items")
	if got := tc.txCount.Load(); got != 0 {
		t.Fatalf("TransactWriteItems call count = %d, want 0 on overflow", got)
	}
}

func TestTransaction_FnReturnsError_NoSDKCall(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	cause := errors.New("validation")
	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		_ = tx.Insert("Orders", rec("k1"))
		return cause
	})
	if err == nil {
		t.Fatal("Transaction: want non-nil error from fn")
	}
	if !errors.Is(err, cause) {
		t.Errorf("returned err does not wrap cause: %v", err)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Errorf("err is %T (%v); want canonical *core.Error wrapping", err, err)
	}
	if got := tc.txCount.Load(); got != 0 {
		t.Fatalf("TransactWriteItems call count = %d, want 0 on fn-error", got)
	}
}

func TestTransaction_FnPanics_RecoversAsInternalError_NoSDKCall(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped Transaction: %v", r)
		}
	}()

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		_ = tx.Insert("Orders", rec("k1"))
		panic("boom")
	})
	assertCoreCode(t, err, core.INTERNAL_ERROR, "dynamodb_transaction_panic_in_fn")
	if got := tc.txCount.Load(); got != 0 {
		t.Fatalf("TransactWriteItems call count = %d, want 0 on panic", got)
	}
}

func TestTransaction_ConditionalCheckFailed_RewritesToConflictToken(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	tc.setNextTxError(newTxCancelErr("ConditionalCheckFailed"))

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		return tx.Insert("Orders", rec("k1"))
	})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_transaction_conditional_check_failed")
	if got := tc.txCount.Load(); got != 1 {
		t.Fatalf("TransactWriteItems call count = %d, want 1 (failure inside SDK call)", got)
	}
}

func TestTransaction_TransactionConflict_RewritesToConflictToken(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	tc.setNextTxError(newTxCancelErr("TransactionConflict"))

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		return tx.Insert("Orders", rec("k1"))
	})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_transaction_concurrent_conflict")
}

func TestTransaction_ProvisionedThroughputExceeded_SurfacesAsRateLimited(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	tc.setNextTxError(newTxCancelErr("ProvisionedThroughputExceeded"))

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		return tx.Insert("Orders", rec("k1"))
	})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.RATE_LIMITED {
		t.Errorf("Code = %v, want RATE_LIMITED", cerr.Code)
	}
}

func TestTransaction_FirstFailedReasonIndex_AttachedToError(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	tc.setNextTxError(newTxCancelErrFull([]string{"None", "ConditionalCheckFailed", "None"}))

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		if e := tx.Insert("Orders", rec("k1")); e != nil {
			return e
		}
		if e := tx.Insert("Orders", rec("k2")); e != nil {
			return e
		}
		return tx.Insert("Orders", rec("k3"))
	})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", cerr.Code)
	}
	if cerr.Message != "dynamodb_transaction_conditional_check_failed" {
		t.Errorf("Message = %q, want dynamodb_transaction_conditional_check_failed", cerr.Message)
	}
	found := false
	for _, k := range cerr.FieldKeys {
		if k == "transaction_item_index" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("FieldKeys = %v, want transaction_item_index present", cerr.FieldKeys)
	}
}

func TestTransaction_ForeignConnection_Rejects(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	err := fx.a.Transaction(context.Background(), &foreignConn{}, func(_ context.Context, _ core.Connection) error {
		t.Fatal("fn must not run on foreign connection")
		return nil
	})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_transaction_foreign_connection")
}

func TestTransaction_UnknownTable_Rejects(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		return tx.Insert("Strangers", rec("k1"))
	})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_transaction_unknown_table")
	if got := tc.txCount.Load(); got != 0 {
		t.Fatalf("TransactWriteItems call count = %d, want 0 on unknown table", got)
	}
}

func TestTransaction_CtxCanceled_PropagatesQueryTimeout(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := fx.a.Transaction(ctx, fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		return tx.Insert("Orders", rec("k1"))
	})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.QUERY_TIMEOUT {
		t.Errorf("Code = %v, want QUERY_TIMEOUT", cerr.Code)
	}
}

func TestTransaction_ThroughputExceeded_OnEnvelope_NotInsideFn(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	tc.setNextTxError(dyn.NewAWSAPIErr("ProvisionedThroughputExceededException", "throttle", 0))

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, c core.Connection) error {
		tx := asTx(t, c)
		return tx.Insert("Orders", rec("k1"))
	})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.RATE_LIMITED {
		t.Errorf("Code = %v, want RATE_LIMITED", cerr.Code)
	}
}

func TestTransaction_EmptyFn_NoSDKCall(t *testing.T) {
	t.Parallel()
	fx := newTxFixture(t)
	tc := fx.drv.lastClient(t)

	err := fx.a.Transaction(context.Background(), fx.conn, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if got := tc.txCount.Load(); got != 0 {
		t.Fatalf("TransactWriteItems call count = %d, want 0 on empty fn", got)
	}
}

func newTxCancelErr(reason string) error {
	return &fakeTxCancelErr{
		code:    "TransactionCanceledException",
		reasons: []string{reason},
	}
}

func newTxCancelErrFull(reasons []string) error {
	return &fakeTxCancelErr{
		code:    "TransactionCanceledException",
		reasons: reasons,
	}
}

type fakeTxCancelErr struct {
	code    string
	reasons []string
}

func (e *fakeTxCancelErr) Error() string {
	return e.code + " (" + strings.Join(e.reasons, ",") + ")"
}

func (e *fakeTxCancelErr) ErrorCode() string { return e.code }

func (e *fakeTxCancelErr) CancellationReasons() []string {
	out := make([]string, len(e.reasons))
	copy(out, e.reasons)
	return out
}
