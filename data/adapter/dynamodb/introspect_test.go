package dynamodb_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

type describeFixture struct {
	a    *dyn.DynamoDBAdapter
	drv  *wrapperDriver
	conn core.Connection
}

func newDescribeFixture(t *testing.T, tables []string) *describeFixture {
	t.Helper()
	drv := newWrapperDriver()
	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{})
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	opts := map[string]string{
		"region": "us-east-1",
		"tables": joinComma(tables),
	}
	for _, tbl := range tables {
		opts["pk_"+tbl] = "id"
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
	return &describeFixture{a: a, drv: drv, conn: conn}
}

func joinComma(s []string) string {
	out := ""
	for i, x := range s {
		if i > 0 {
			out += ","
		}
		out += x
	}
	return out
}

func registerTable(t *testing.T, drv *wrapperDriver, td dyn.TableDescription) {
	t.Helper()
	wc := drv.lastClient(t)
	wc.inner.RegisterTable(td)
}

func TestIntrospect_SingleTable_HashOnly(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Orders"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName:   "Orders",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "id", AttributeType: "S"},
		},
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "id", KeyType: "HASH"},
		},
	})

	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if sch.AdapterID != "dynamodb" {
		t.Errorf("AdapterID = %q, want dynamodb", sch.AdapterID)
	}
	if sch.SourceID != "s1" {
		t.Errorf("SourceID = %q, want s1", sch.SourceID)
	}
	if got := len(sch.Objects); got != 1 {
		t.Fatalf("Objects = %d, want 1", got)
	}
	obj := sch.Objects[0]
	if obj.Name != "Orders" || obj.Kind != "table" {
		t.Errorf("Object[0] = (%q, %q), want (Orders, table)", obj.Name, obj.Kind)
	}
	if got := len(obj.Columns); got != 1 {
		t.Fatalf("Columns = %d, want 1", got)
	}
	if obj.Columns[0].Name != "id" || obj.Columns[0].DataType != "S" {
		t.Errorf("Columns[0] = (%q, %q), want (id, S)", obj.Columns[0].Name, obj.Columns[0].DataType)
	}
}

func TestIntrospect_CompositeKey_EmitsBothAttributes(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Events"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName:   "Events",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "pk", AttributeType: "S"},
			{AttributeName: "sk", AttributeType: "N"},
		},
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "sk", KeyType: "RANGE"},
		},
	})

	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	cols := sch.Objects[0].Columns
	if len(cols) != 2 {
		t.Fatalf("Columns = %d, want 2", len(cols))
	}
	types := map[string]string{cols[0].Name: cols[0].DataType, cols[1].Name: cols[1].DataType}
	if types["pk"] != "S" || types["sk"] != "N" {
		t.Errorf("types = %+v, want pk=S sk=N", types)
	}
}

func TestIntrospect_MultipleTables_OrderedByCfg(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"A", "B", "C"})
	for _, name := range []string{"A", "B", "C"} {
		registerTable(t, fx.drv, dyn.TableDescription{
			TableName:   name,
			TableStatus: "ACTIVE",
			AttributeDefinitions: []dyn.AttributeDefinition{
				{AttributeName: "id", AttributeType: "S"},
			},
			KeySchema: []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
		})
	}
	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if got := len(sch.Objects); got != 3 {
		t.Fatalf("Objects = %d, want 3", got)
	}
	for i, name := range []string{"A", "B", "C"} {
		if sch.Objects[i].Name != name {
			t.Errorf("Objects[%d].Name = %q, want %q", i, sch.Objects[i].Name, name)
		}
	}
}

func TestIntrospect_EmitsGSI_AsSeparateObject(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Orders"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName:   "Orders",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "id", AttributeType: "S"},
			{AttributeName: "customer", AttributeType: "S"},
		},
		KeySchema: []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
		GlobalSecondaryIndexes: []dyn.GSIDescription{
			{
				IndexName: "ByCustomer",
				KeySchema: []dyn.KeySchemaElement{
					{AttributeName: "customer", KeyType: "HASH"},
				},
				Projection: dyn.Projection{ProjectionType: "ALL"},
				ProvisionedThroughput: &dyn.ProvisionedThroughputDescription{
					ReadCapacityUnits:  10,
					WriteCapacityUnits: 5,
				},
				IndexStatus: "ACTIVE",
			},
		},
	})

	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(sch.Objects) != 2 {
		t.Fatalf("Objects = %d, want 2 (1 table + 1 gsi)", len(sch.Objects))
	}
	gsi := sch.Objects[1]
	if gsi.Kind != "gsi" {
		t.Errorf("gsi.Kind = %q, want gsi", gsi.Kind)
	}
	if gsi.Name != "Orders.ByCustomer" {
		t.Errorf("gsi.Name = %q, want Orders.ByCustomer", gsi.Name)
	}
	if len(gsi.Columns) != 1 || gsi.Columns[0].Name != "customer" {
		t.Errorf("gsi.Columns = %+v, want one customer column", gsi.Columns)
	}
}

func TestIntrospect_EmitsLSI_AsSeparateObject(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Events"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName:   "Events",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "pk", AttributeType: "S"},
			{AttributeName: "sk", AttributeType: "N"},
			{AttributeName: "ts", AttributeType: "N"},
		},
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "sk", KeyType: "RANGE"},
		},
		LocalSecondaryIndexes: []dyn.LSIDescription{
			{
				IndexName: "ByTime",
				KeySchema: []dyn.KeySchemaElement{
					{AttributeName: "pk", KeyType: "HASH"},
					{AttributeName: "ts", KeyType: "RANGE"},
				},
				Projection: dyn.Projection{ProjectionType: "KEYS_ONLY"},
			},
		},
	})

	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(sch.Objects) != 2 {
		t.Fatalf("Objects = %d, want 2 (1 table + 1 lsi)", len(sch.Objects))
	}
	lsi := sch.Objects[1]
	if lsi.Kind != "lsi" || lsi.Name != "Events.ByTime" {
		t.Errorf("lsi = (%q, %q), want (Events.ByTime, lsi)", lsi.Name, lsi.Kind)
	}
	if len(lsi.Columns) != 2 {
		t.Errorf("lsi.Columns = %d, want 2", len(lsi.Columns))
	}
}

func TestIntrospect_MissingTable_NonFatal_SkippedFromSchema(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Present", "Missing"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName:   "Present",
		TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{
			{AttributeName: "id", AttributeType: "S"},
		},
		KeySchema: []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})

	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(sch.Objects) != 1 || sch.Objects[0].Name != "Present" {
		t.Fatalf("Objects = %+v, want only Present", sch.Objects)
	}
}

func TestIntrospect_DeletingTable_Skipped(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Live", "Dying"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName: "Live", TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{{AttributeName: "id", AttributeType: "S"}},
		KeySchema:            []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName: "Dying", TableStatus: "DELETING",
		AttributeDefinitions: []dyn.AttributeDefinition{{AttributeName: "id", AttributeType: "S"}},
		KeySchema:            []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})

	sch, err := fx.a.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	names := make([]string, 0, len(sch.Objects))
	for _, o := range sch.Objects {
		names = append(names, o.Name)
	}
	if len(names) != 1 || names[0] != "Live" {
		t.Errorf("Objects = %+v, want only Live (Dying must be skipped)", names)
	}
}

func TestIntrospect_ConcurrentCalls_RaceFree(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Orders"})
	registerTable(t, fx.drv, dyn.TableDescription{
		TableName: "Orders", TableStatus: "ACTIVE",
		AttributeDefinitions: []dyn.AttributeDefinition{{AttributeName: "id", AttributeType: "S"}},
		KeySchema:            []dyn.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})

	const goroutines = 16
	var wg sync.WaitGroup
	wg.Add(goroutines)
	var errs atomic.Int32
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			if _, err := fx.a.Introspect(context.Background(), fx.conn); err != nil {
				errs.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := errs.Load(); got != 0 {
		t.Errorf("errors under concurrency = %d, want 0", got)
	}
}

func TestIntrospect_ForeignConnection_Rejects(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Orders"})
	_, err := fx.a.Introspect(context.Background(), &foreignConn{})
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_introspect_foreign_connection")
}

func TestIntrospect_ServiceError_OnAllTables_Surfaces(t *testing.T) {
	t.Parallel()
	fx := newDescribeFixture(t, []string{"Onlyone"})
	wc := fx.drv.lastClient(t)
	wc.inner.InjectNextError(dyn.NewAWSAPIErr("InternalServerError", "boom", 0))

	_, err := fx.a.Introspect(context.Background(), fx.conn)
	if err == nil {
		t.Fatal("expected service error to surface when ALL tables fail")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T (%v); want *core.Error", err, err)
	}
	if ce.Code == core.INVALID_QUERY {
		t.Errorf("Code = %v, want a non-INVALID_QUERY transient/server class", ce.Code)
	}
}
