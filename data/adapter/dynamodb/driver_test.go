package dynamodb_test

import (
	"context"
	"errors"
	"testing"

	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

func strPtr(s string) *string { return &s }
func boolPtr(b bool) *bool    { return &b }

func seedTable(t *testing.T, fc *dyn.FakeClient) {
	t.Helper()
	fc.RegisterTable(dyn.TableDescription{
		TableName:   "users",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "pk", AttributeType: "S"},
		},
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
		},
		ItemCount: 0,
	})
}

func openFake(t *testing.T) (context.Context, *dyn.FakeDriver, dyn.Client) {
	t.Helper()
	ctx := context.Background()
	d := dyn.NewFakeDriver()
	c, err := d.Open(ctx, dyn.DynamoConfig{Region: "us-east-1", Tables: []string{"users"}})
	if err != nil {
		t.Fatalf("Open: unexpected error: %v", err)
	}
	if c == nil {
		t.Fatal("Open: returned nil Client")
	}
	return ctx, d, c
}

func fakeClientFrom(t *testing.T, c dyn.Client) *dyn.FakeClient {
	t.Helper()
	fc, ok := c.(*dyn.FakeClient)
	if !ok {
		t.Fatalf("Client is not *dyn.FakeClient (got %T)", c)
	}
	return fc
}

func TestDriverOpenRecordsConfig(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	d := dyn.NewFakeDriver()
	cfg := dyn.DynamoConfig{Region: "us-west-2", Tables: []string{"orders"}}
	if _, err := d.Open(ctx, cfg); err != nil {
		t.Fatalf("Open: %v", err)
	}
	dialed := d.DialedConfigs()
	if len(dialed) != 1 || dialed[0].Region != "us-west-2" {
		t.Fatalf("DialedConfigs = %+v, want one cfg with Region us-west-2", dialed)
	}
}

func TestDriverOpenReturnsIsolatedClients(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	d := dyn.NewFakeDriver()
	d.RegisterTable(dyn.TableDescription{
		TableName:   "orders",
		TableStatus: "ACTIVE",
		KeySchema:   []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})
	cfg := dyn.DynamoConfig{Region: "us-west-2", Tables: []string{"orders"}}

	c1, err := d.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open #1: %v", err)
	}
	c2, err := d.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open #2: %v", err)
	}
	if c1 == c2 {
		t.Fatal("Open returned the same client twice; per-Open isolation broken")
	}
	pk := dyn.AttrValue{S: strPtr("k1")}
	if _, err := c1.PutItem(ctx, dyn.PutItemInput{
		TableName: "orders",
		Item:      dyn.Item{"id": pk},
	}); err != nil {
		t.Fatalf("PutItem on c1: %v", err)
	}
	got, err := c2.GetItem(ctx, dyn.GetItemInput{
		TableName: "orders",
		Key:       map[string]dyn.AttrValue{"id": pk},
	})
	if err != nil {
		t.Fatalf("GetItem on c2: %v", err)
	}
	if got.Item != nil {
		t.Fatalf("c2 saw c1's item: %v — clients are not isolated", got.Item)
	}
}

func TestClientCloseIdempotent(t *testing.T) {
	t.Parallel()
	_, _, c := openFake(t)
	if err := c.Close(); err != nil {
		t.Fatalf("Close #1: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close #2: %v", err)
	}
}

func TestGetItemHitAndMiss(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	if _, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item: dyn.Item{
			"pk":   dyn.AttrValue{S: strPtr("u1")},
			"name": dyn.AttrValue{S: strPtr("Alice")},
		},
	}); err != nil {
		t.Fatalf("PutItem seed: %v", err)
	}

	got, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	})
	if err != nil {
		t.Fatalf("GetItem hit: %v", err)
	}
	if got.Item == nil {
		t.Fatal("GetItem hit: Item == nil, want populated")
	}
	if got.Item["name"].S == nil || *got.Item["name"].S != "Alice" {
		t.Errorf("GetItem hit: name = %+v, want Alice", got.Item["name"])
	}

	miss, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("does-not-exist")}},
	})
	if err != nil {
		t.Fatalf("GetItem miss: %v", err)
	}
	if miss.Item != nil {
		t.Errorf("GetItem miss: Item = %+v, want nil", miss.Item)
	}
}

func TestBatchGetItemPerTableAndUnprocessed(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)
	fc.RegisterTable(dyn.TableDescription{
		TableName: "orders",
		KeySchema: []dyn.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}},
	})

	mustPut := func(table, pk string) {
		if _, err := c.PutItem(ctx, dyn.PutItemInput{
			TableName: table,
			Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr(pk)}},
		}); err != nil {
			t.Fatalf("PutItem %s/%s: %v", table, pk, err)
		}
	}
	mustPut("users", "u1")
	mustPut("orders", "o1")

	out, err := c.BatchGetItem(ctx, dyn.BatchGetItemInput{
		RequestItems: map[string][]map[string]dyn.AttrValue{
			"users":  {{"pk": {S: strPtr("u1")}}},
			"orders": {{"pk": {S: strPtr("o1")}}},
		},
	})
	if err != nil {
		t.Fatalf("BatchGetItem: %v", err)
	}
	if len(out.Responses["users"]) != 1 || len(out.Responses["orders"]) != 1 {
		t.Fatalf("Responses = %+v, want one item per table", out.Responses)
	}

	fc.InjectNextUnprocessedKeys(map[string][]map[string]dyn.AttrValue{
		"users": {{"pk": {S: strPtr("u1")}}},
	})
	out2, err := c.BatchGetItem(ctx, dyn.BatchGetItemInput{
		RequestItems: map[string][]map[string]dyn.AttrValue{
			"users": {{"pk": {S: strPtr("u1")}}},
		},
	})
	if err != nil {
		t.Fatalf("BatchGetItem #2: %v", err)
	}
	if len(out2.UnprocessedKeys["users"]) != 1 {
		t.Errorf("UnprocessedKeys = %+v, want injected key on users", out2.UnprocessedKeys)
	}

	out3, err := c.BatchGetItem(ctx, dyn.BatchGetItemInput{
		RequestItems: map[string][]map[string]dyn.AttrValue{
			"users": {{"pk": {S: strPtr("u1")}}},
		},
	})
	if err != nil {
		t.Fatalf("BatchGetItem #3: %v", err)
	}
	if len(out3.UnprocessedKeys) != 0 {
		t.Errorf("UnprocessedKeys did not drain: %+v", out3.UnprocessedKeys)
	}
}

func TestQueryByKeyConditionExpression(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	for _, id := range []string{"u1", "u2", "u3"} {
		if _, err := c.PutItem(ctx, dyn.PutItemInput{
			TableName: "users",
			Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr(id)}},
		}); err != nil {
			t.Fatalf("PutItem seed %s: %v", id, err)
		}
	}

	out, err := c.Query(ctx, dyn.QueryInput{
		TableName:              "users",
		KeyConditionExpression: "pk = :pk",
		ExpressionAttributeValues: map[string]dyn.AttrValue{
			":pk": {S: strPtr("u2")},
		},
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if out.Count != 1 || len(out.Items) != 1 {
		t.Fatalf("Query Count = %d, Items = %d, want 1/1", out.Count, len(out.Items))
	}
	if got := out.Items[0]["pk"].S; got == nil || *got != "u2" {
		t.Errorf("Query Items[0].pk = %v, want u2", got)
	}
}

func TestScanReturnsEverything(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	for _, id := range []string{"a", "b", "c", "d"} {
		if _, err := c.PutItem(ctx, dyn.PutItemInput{
			TableName: "users",
			Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr(id)}},
		}); err != nil {
			t.Fatalf("PutItem seed %s: %v", id, err)
		}
	}

	out, err := c.Scan(ctx, dyn.ScanInput{TableName: "users"})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if out.Count != 4 || len(out.Items) != 4 {
		t.Errorf("Scan Count = %d, Items = %d, want 4/4", out.Count, len(out.Items))
	}
}

func TestPutItemStoresAndDefensivelyCopies(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	item := dyn.Item{
		"pk":   dyn.AttrValue{S: strPtr("u1")},
		"name": dyn.AttrValue{S: strPtr("Alice")},
	}
	if _, err := c.PutItem(ctx, dyn.PutItemInput{TableName: "users", Item: item}); err != nil {
		t.Fatalf("PutItem: %v", err)
	}

	*item["name"].S = "Mallory"

	got, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	})
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if got.Item["name"].S == nil || *got.Item["name"].S != "Alice" {
		t.Errorf("defensive copy violated: got name=%v, want Alice", got.Item["name"].S)
	}
}

func TestPutItemConditionalFailure(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	if _, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u1")}},
	}); err != nil {
		t.Fatalf("PutItem #1: %v", err)
	}

	_, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName:           "users",
		Item:                dyn.Item{"pk": dyn.AttrValue{S: strPtr("u1")}},
		ConditionExpression: "attribute_not_exists(pk)",
	})
	if err == nil {
		t.Fatal("PutItem #2: want ConditionalCheckFailedException, got nil")
	}
	var apiErr interface{ ErrorCode() string }
	if !errors.As(err, &apiErr) {
		t.Fatalf("PutItem #2: error does not expose ErrorCode(): %v", err)
	}
	if apiErr.ErrorCode() != "ConditionalCheckFailedException" {
		t.Errorf("PutItem #2: ErrorCode = %q, want ConditionalCheckFailedException", apiErr.ErrorCode())
	}
}

func TestUpdateItemSetAndRemove(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	if _, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item: dyn.Item{
			"pk":   dyn.AttrValue{S: strPtr("u1")},
			"name": dyn.AttrValue{S: strPtr("Alice")},
			"age":  dyn.AttrValue{N: strPtr("30")},
		},
	}); err != nil {
		t.Fatalf("PutItem seed: %v", err)
	}

	if _, err := c.UpdateItem(ctx, dyn.UpdateItemInput{
		TableName:        "users",
		Key:              map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
		UpdateExpression: "SET #n = :v",
		ExpressionAttributeNames: map[string]string{
			"#n": "name",
		},
		ExpressionAttributeValues: map[string]dyn.AttrValue{
			":v": {S: strPtr("Alice2")},
		},
	}); err != nil {
		t.Fatalf("UpdateItem SET: %v", err)
	}

	got, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	})
	if err != nil {
		t.Fatalf("GetItem post-SET: %v", err)
	}
	if got.Item["name"].S == nil || *got.Item["name"].S != "Alice2" {
		t.Errorf("post-SET name = %v, want Alice2", got.Item["name"].S)
	}

	if _, err := c.UpdateItem(ctx, dyn.UpdateItemInput{
		TableName:        "users",
		Key:              map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
		UpdateExpression: "REMOVE #m",
		ExpressionAttributeNames: map[string]string{
			"#m": "age",
		},
	}); err != nil {
		t.Fatalf("UpdateItem REMOVE: %v", err)
	}

	got2, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	})
	if err != nil {
		t.Fatalf("GetItem post-REMOVE: %v", err)
	}
	if _, present := got2.Item["age"]; present {
		t.Errorf("post-REMOVE age still present: %+v", got2.Item)
	}
}

func TestDeleteItemRemovesByKey(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	if _, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u1")}},
	}); err != nil {
		t.Fatalf("PutItem seed: %v", err)
	}
	if _, err := c.DeleteItem(ctx, dyn.DeleteItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	}); err != nil {
		t.Fatalf("DeleteItem: %v", err)
	}
	got, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	})
	if err != nil {
		t.Fatalf("GetItem post-delete: %v", err)
	}
	if got.Item != nil {
		t.Errorf("post-delete: Item = %+v, want nil", got.Item)
	}
}

func TestTransactWriteItemsAtomic(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	if _, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u1")}},
	}); err != nil {
		t.Fatalf("PutItem seed: %v", err)
	}

	if _, err := c.TransactWriteItems(ctx, dyn.TransactWriteItemsInput{
		Items: []dyn.TransactWriteItem{
			{Put: &dyn.PutItemInput{
				TableName: "users",
				Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u2")}},
			}},
			{Put: &dyn.PutItemInput{
				TableName: "users",
				Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u3")}},
			}},
		},
	}); err != nil {
		t.Fatalf("TransactWriteItems happy: %v", err)
	}

	_, err := c.TransactWriteItems(ctx, dyn.TransactWriteItemsInput{
		Items: []dyn.TransactWriteItem{
			{Put: &dyn.PutItemInput{
				TableName: "users",
				Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u4")}},
			}},
			{Put: &dyn.PutItemInput{
				TableName:           "users",
				Item:                dyn.Item{"pk": dyn.AttrValue{S: strPtr("u1")}},
				ConditionExpression: "attribute_not_exists(pk)",
			}},
		},
	})
	if err == nil {
		t.Fatal("TransactWriteItems conflict: want TransactionCanceledException, got nil")
	}
	var apiErr interface{ ErrorCode() string }
	if !errors.As(err, &apiErr) {
		t.Fatalf("TransactWriteItems conflict: error has no ErrorCode(): %v", err)
	}
	if apiErr.ErrorCode() != "TransactionCanceledException" {
		t.Errorf("TransactWriteItems conflict: ErrorCode = %q, want TransactionCanceledException", apiErr.ErrorCode())
	}

	got, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u4")}},
	})
	if err != nil {
		t.Fatalf("GetItem after rollback: %v", err)
	}
	if got.Item != nil {
		t.Errorf("rollback violated: u4 visible after aborted txn: %+v", got.Item)
	}
}

func TestDescribeTableReturnsRegisteredSchema(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	want := dyn.TableDescription{
		TableName:   "users",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "pk", AttributeType: "S"},
		},
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
		},
		ItemCount: 17,
	}
	fc.RegisterTable(want)

	got, err := c.DescribeTable(ctx, dyn.DescribeTableInput{TableName: "users"})
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	if got.Table.TableName != "users" || got.Table.TableStatus != "ACTIVE" {
		t.Errorf("Table = %+v, want users/ACTIVE", got.Table)
	}
	if got.Table.ItemCount != 17 {
		t.Errorf("ItemCount = %d, want 17", got.Table.ItemCount)
	}
	if len(got.Table.KeySchema) != 1 || got.Table.KeySchema[0].KeyType != "HASH" {
		t.Errorf("KeySchema = %+v, want one HASH on pk", got.Table.KeySchema)
	}
}

func TestInjectNextErrorDrainsAfterOneCall(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	want := dyn.NewAWSAPIErr("ProvisionedThroughputExceededException", "throttled", 0)
	fc.InjectNextError(want)

	_, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	})
	if !errors.Is(err, want) {
		t.Fatalf("first call: err = %v, want injected %v", err, want)
	}

	if _, err := c.GetItem(ctx, dyn.GetItemInput{
		TableName: "users",
		Key:       map[string]dyn.AttrValue{"pk": {S: strPtr("u1")}},
	}); err != nil {
		t.Fatalf("second call: unexpected error %v", err)
	}
}

func TestInjectNextCapacityAttachesOnce(t *testing.T) {
	t.Parallel()
	ctx, _, c := openFake(t)
	fc := fakeClientFrom(t, c)
	seedTable(t, fc)

	fc.InjectNextCapacity(dyn.ConsumedCapacity{
		TableName:     "users",
		CapacityUnits: 3.5,
	})

	first, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u1")}},
	})
	if err != nil {
		t.Fatalf("first PutItem: %v", err)
	}
	if first.ConsumedCapacity == nil || first.ConsumedCapacity.CapacityUnits != 3.5 {
		t.Fatalf("first ConsumedCapacity = %+v, want CU=3.5", first.ConsumedCapacity)
	}

	second, err := c.PutItem(ctx, dyn.PutItemInput{
		TableName: "users",
		Item:      dyn.Item{"pk": dyn.AttrValue{S: strPtr("u2")}},
	})
	if err != nil {
		t.Fatalf("second PutItem: %v", err)
	}
	if second.ConsumedCapacity != nil {
		t.Errorf("second ConsumedCapacity = %+v, want nil (injection drained)", second.ConsumedCapacity)
	}
}

func TestAWSAPIErr_ExposesErrorCodeAndMessage(t *testing.T) {
	t.Parallel()
	e := dyn.NewAWSAPIErr("ThrottlingException", "rate exceeded", 0)
	if e.Error() == "" {
		t.Error("Error() returned empty string")
	}
	if e.ErrorCode() != "ThrottlingException" {
		t.Errorf("ErrorCode() = %q, want ThrottlingException", e.ErrorCode())
	}
	_ = boolPtr(true)
}
