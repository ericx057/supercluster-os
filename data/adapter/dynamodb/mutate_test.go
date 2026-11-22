package dynamodb_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

type mutateFixture struct {
	a    *dyn.DynamoDBAdapter
	drv  *wrapperDriver
	conn core.Connection
}

func newMutateFixture(t *testing.T, table, pkName, skName string) *mutateFixture {
	t.Helper()
	drv := newWrapperDriver()

	td := dyn.TableDescription{
		TableName:   table,
		TableStatus: "ACTIVE",
		KeySchema:   []dyn.KeySchemaElement{{AttributeName: pkName, KeyType: "HASH"}},
	}
	if skName != "" {
		td.KeySchema = append(td.KeySchema, dyn.KeySchemaElement{AttributeName: skName, KeyType: "RANGE"})
	}
	drv.RegisterTable(td)

	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{})
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	opts := map[string]string{
		"region":      "us-east-1",
		"tables":      table,
		"pk_" + table: pkName,
	}
	if skName != "" {
		opts["sk_"+table] = skName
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
	return &mutateFixture{a: a, drv: drv, conn: conn}
}

func makeMutation(verb core.MutationVerb, target string) core.Mutation {
	return core.Mutation{
		Source:         "s1",
		Verb:           verb,
		Target:         target,
		IdempotencyKey: "idem-key-1",
	}
}

type putCapture struct {
	mu    sync.Mutex
	calls []dyn.PutItemInput
}

func (c *putCapture) record(in dyn.PutItemInput) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, in)
}

type updateCapture struct {
	mu    sync.Mutex
	calls []dyn.UpdateItemInput
}

func (c *updateCapture) record(in dyn.UpdateItemInput) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, in)
}

type deleteCapture struct {
	mu    sync.Mutex
	calls []dyn.DeleteItemInput
}

func (c *deleteCapture) record(in dyn.DeleteItemInput) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, in)
}

func installPutHook(wc *wrapperClient) *putCapture {
	captured := &putCapture{}
	wc.setPutItemHook(func(ctx context.Context, in dyn.PutItemInput) (dyn.PutItemOutput, error) {
		captured.record(in)
		return wc.inner.PutItem(ctx, in)
	})
	return captured
}

func installUpdateHook(wc *wrapperClient) *updateCapture {
	captured := &updateCapture{}
	wc.setUpdateItemHook(func(ctx context.Context, in dyn.UpdateItemInput) (dyn.UpdateItemOutput, error) {
		captured.record(in)
		return wc.inner.UpdateItem(ctx, in)
	})
	return captured
}

func installDeleteHook(wc *wrapperClient) *deleteCapture {
	captured := &deleteCapture{}
	wc.setDeleteItemHook(func(ctx context.Context, in dyn.DeleteItemInput) (dyn.DeleteItemOutput, error) {
		captured.record(in)
		return wc.inner.DeleteItem(ctx, in)
	})
	return captured
}

func TestMutate_Insert_PutsItem_WithIdempotencyGuard(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installPutHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.Record = map[string]core.FilterValue{
		"id":  core.NewStringFilterValue("k1"),
		"val": core.NewStringFilterValue("hi"),
	}
	res, err := fx.a.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
	if res.AdapterID != core.AdapterID("dynamodb") {
		t.Errorf("AdapterID = %q, want dynamodb", res.AdapterID)
	}

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 1 {
		t.Fatalf("PutItem calls = %d, want 1", len(captured.calls))
	}
	in := captured.calls[0]
	if in.TableName != "Orders" {
		t.Errorf("TableName = %q, want Orders", in.TableName)
	}
	if !strings.Contains(in.ConditionExpression, "attribute_not_exists(") {
		t.Errorf("ConditionExpression = %q, want attribute_not_exists(#nX)", in.ConditionExpression)
	}
	foundIDPlaceholder := false
	for placeholder, ident := range in.ExpressionAttributeNames {
		if ident == "id" && strings.Contains(in.ConditionExpression, placeholder) {
			foundIDPlaceholder = true
			break
		}
	}
	if !foundIDPlaceholder {
		t.Errorf("guard does not reference pk via ExpressionAttributeNames: expr=%q names=%v",
			in.ConditionExpression, in.ExpressionAttributeNames)
	}
}

func TestMutate_Insert_IdempotencyKeyReused_ReturnsConflict(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	wc := fx.drv.lastClient(t)
	wc.inner.InjectNextError(dyn.NewAWSAPIErr(
		"ConditionalCheckFailedException", "item exists", 0,
	))

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.IdempotencyKey = "duplicate-key-42"
	m.Record = map[string]core.FilterValue{
		"id": core.NewStringFilterValue("k1"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_idempotency_key_reused")

	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if !containsString(ce.FieldKeys, "idempotency_key") {
		t.Errorf("FieldKeys = %v, want to contain idempotency_key", ce.FieldKeys)
	}
}

func TestMutate_Insert_MissingPK_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installPutHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.Record = map[string]core.FilterValue{
		"val": core.NewStringFilterValue("no-pk"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_insert_missing_pk")

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 0 {
		t.Errorf("PutItem dispatched %d calls; want 0 (guard MUST fire pre-dispatch)", len(captured.calls))
	}
}

func TestMutate_Insert_UnsupportedValueType_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.Record = map[string]core.FilterValue{
		"id":  core.NewStringFilterValue("k1"),
		"bad": {},
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_expr_value_unsupported_type")
}

func TestMutate_Update_SetAndRemoveCombined_AppliesAtomically(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installUpdateHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbUpdate, "Orders")
	m.Conditions = core.FilterDoc{Root: qeq("id", core.NewStringFilterValue("k1"))}
	m.Record = map[string]core.FilterValue{
		"val":  core.NewStringFilterValue("updated"),
		"drop": core.NewNullFilterValue(),
	}
	res, err := fx.a.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 1 {
		t.Fatalf("UpdateItem calls = %d, want 1 (set+remove atomic)", len(captured.calls))
	}
	in := captured.calls[0]
	if in.TableName != "Orders" {
		t.Errorf("TableName = %q, want Orders", in.TableName)
	}
	if in.Key == nil || in.Key["id"].S == nil || *in.Key["id"].S != "k1" {
		t.Errorf("Key[id] = %v, want S=k1", in.Key["id"])
	}
	if !strings.Contains(in.UpdateExpression, "SET ") {
		t.Errorf("UpdateExpression = %q, want SET clause", in.UpdateExpression)
	}
	if !strings.Contains(in.UpdateExpression, "REMOVE ") {
		t.Errorf("UpdateExpression = %q, want REMOVE clause", in.UpdateExpression)
	}
}

func TestMutate_Update_WhereNotPureKey_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installUpdateHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbUpdate, "Orders")
	m.Conditions = core.FilterDoc{Root: qand(
		qeq("id", core.NewStringFilterValue("k1")),
		qeq("status", core.NewStringFilterValue("paid")),
	)}
	m.Record = map[string]core.FilterValue{
		"val": core.NewStringFilterValue("updated"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_update_where_not_key")

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 0 {
		t.Errorf("UpdateItem dispatched %d calls; want 0 (guard MUST fire pre-dispatch)", len(captured.calls))
	}
}

func TestMutate_Update_EmptyRecord_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")

	m := makeMutation(core.MutationVerbUpdate, "Orders")
	m.Conditions = core.FilterDoc{Root: qeq("id", core.NewStringFilterValue("k1"))}
	m.Record = map[string]core.FilterValue{}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_expr_update_empty_record")
}

func TestMutate_Update_ConditionalCheckFailed_ReturnsConflict(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	wc := fx.drv.lastClient(t)
	wc.inner.InjectNextError(dyn.NewAWSAPIErr(
		"ConditionalCheckFailedException", "expected version mismatch", 0,
	))

	m := makeMutation(core.MutationVerbUpdate, "Orders")
	m.Conditions = core.FilterDoc{Root: qeq("id", core.NewStringFilterValue("k1"))}
	m.Record = map[string]core.FilterValue{
		"val": core.NewStringFilterValue("updated"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_update_conflict")
}

func TestMutate_Delete_RemovesByKey(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installDeleteHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbDelete, "Orders")
	m.Conditions = core.FilterDoc{Root: qeq("id", core.NewStringFilterValue("k1"))}
	res, err := fx.a.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 1 {
		t.Fatalf("DeleteItem calls = %d, want 1", len(captured.calls))
	}
	in := captured.calls[0]
	if in.TableName != "Orders" {
		t.Errorf("TableName = %q, want Orders", in.TableName)
	}
	if in.Key == nil || in.Key["id"].S == nil || *in.Key["id"].S != "k1" {
		t.Errorf("Key[id] = %v, want S=k1", in.Key["id"])
	}
}

func TestMutate_Delete_RecordNotEmpty_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installDeleteHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbDelete, "Orders")
	m.Conditions = core.FilterDoc{Root: qeq("id", core.NewStringFilterValue("k1"))}
	m.Record = map[string]core.FilterValue{
		"val": core.NewStringFilterValue("should-not-be-here"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_delete_record_must_be_empty")

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 0 {
		t.Errorf("DeleteItem dispatched %d calls; want 0 (guard MUST fire pre-dispatch)", len(captured.calls))
	}
}

func TestMutate_Delete_WhereNotPureKey_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	captured := installDeleteHook(fx.drv.lastClient(t))

	m := makeMutation(core.MutationVerbDelete, "Orders")
	m.Conditions = core.FilterDoc{Root: qand(
		qeq("id", core.NewStringFilterValue("k1")),
		qeq("status", core.NewStringFilterValue("paid")),
	)}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_update_where_not_key")

	captured.mu.Lock()
	defer captured.mu.Unlock()
	if len(captured.calls) != 0 {
		t.Errorf("DeleteItem dispatched %d calls; want 0 (guard MUST fire pre-dispatch)", len(captured.calls))
	}
}

func TestMutate_UnknownVerb_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")

	m := makeMutation(core.MutationVerbUnspecified, "Orders")
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_unknown_verb")
}

func TestMutate_UnknownTable_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")

	m := makeMutation(core.MutationVerbInsert, "Strangers")
	m.Record = map[string]core.FilterValue{
		"id": core.NewStringFilterValue("k1"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_unknown_table")
}

func TestMutate_ForeignConnection_Rejects(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.Record = map[string]core.FilterValue{
		"id": core.NewStringFilterValue("k1"),
	}
	_, err := fx.a.Mutate(context.Background(), &foreignConn{}, m)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_mutate_foreign_connection")
}

func TestMutate_ThrottleSurfacesAsRateLimited(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	wc := fx.drv.lastClient(t)
	wc.inner.InjectNextError(dyn.NewAWSAPIErr("ThrottlingException", "rate exceeded", 0))

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.Record = map[string]core.FilterValue{
		"id": core.NewStringFilterValue("k1"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.RATE_LIMITED {
		t.Errorf("Code = %v, want RATE_LIMITED", cerr.Code)
	}
}

func TestMutate_CtxCanceled_SurfacesAsQueryTimeout(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t, "Orders", "id", "")
	wc := fx.drv.lastClient(t)
	wc.setPutItemHook(func(ctx context.Context, in dyn.PutItemInput) (dyn.PutItemOutput, error) {
		return dyn.PutItemOutput{}, context.DeadlineExceeded
	})

	m := makeMutation(core.MutationVerbInsert, "Orders")
	m.Record = map[string]core.FilterValue{
		"id": core.NewStringFilterValue("k1"),
	}
	_, err := fx.a.Mutate(context.Background(), fx.conn, m)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if cerr.Code != core.QUERY_TIMEOUT {
		t.Errorf("Code = %v, want QUERY_TIMEOUT", cerr.Code)
	}
}

func containsString(haystack []string, needle string) bool {
	for _, s := range haystack {
		if s == needle {
			return true
		}
	}
	return false
}
