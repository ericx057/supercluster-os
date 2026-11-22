package mongodb

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type introspectFixture struct {
	adapter *MongoDBAdapter
	driver  *fakeDriver
	db      *fakeDatabase
	conn    core.Connection
}

func newIntrospectFixture(t *testing.T, sampleSize int, explicitSchemaJSON string) *introspectFixture {
	t.Helper()
	drv := &fakeDriver{}
	a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	opts := map[string]string{
		"host":              "127.0.0.1",
		"database":          "appdb",
		"statement_timeout": "20s",
	}
	if sampleSize > 0 {
		opts["sample_size"] = strconv.Itoa(sampleSize)
	}
	if explicitSchemaJSON != "" {
		opts["explicit_schema_json"] = explicitSchemaJSON
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", Options: opts,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	db := drv.client.Database("appdb").(*fakeDatabase)
	return &introspectFixture{adapter: a, driver: drv, db: db, conn: conn}
}

func TestMongoDBAdapter_Introspect_EmptyDatabase_EmptySchema(t *testing.T) {
	t.Parallel()
	fx := newIntrospectFixture(t, 0, "")
	got, err := fx.adapter.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(got.Objects) != 0 {
		t.Errorf("expected zero collections, got %d", len(got.Objects))
	}
	if got.TenantID != "t" || got.SourceID != "s" || string(got.AdapterID) != "mongodb" {
		t.Errorf("meta = %+v, want t/s/mongodb", got)
	}
}

func TestMongoDBAdapter_Introspect_SeededCollections_ProducesSchemaPerCollection(t *testing.T) {
	t.Parallel()
	fx := newIntrospectFixture(t, 0, "")
	users := fx.db.Collection("users").(*fakeCollection)
	users.Seed(
		map[string]any{"_id": "u1", "name": "alice"},
		map[string]any{"_id": "u2", "name": "bob", "age": int64(30)},
	)
	events := fx.db.Collection("events").(*fakeCollection)
	events.Seed(
		map[string]any{"ts": "2026-01-01"},
	)

	got, err := fx.adapter.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(got.Objects) != 2 {
		t.Fatalf("expected 2 objects, got %d", len(got.Objects))
	}
	byName := map[string]core.SchemaObject{}
	for _, o := range got.Objects {
		byName[o.Name] = o
	}
	u, ok := byName["users"]
	if !ok {
		t.Fatal("users object missing")
	}
	if u.Kind != "collection" {
		t.Errorf("users.Kind = %q, want collection", u.Kind)
	}
	cols := columnNames(u.Columns)

	if !sliceContainsAll(cols, []string{"_id", "name", "age"}) {
		t.Errorf("users columns = %v, want at least _id, name, age", cols)
	}
}

func TestMongoDBAdapter_Introspect_InfersBSONLikeDataTypes(t *testing.T) {
	t.Parallel()
	fx := newIntrospectFixture(t, 0, "")
	c := fx.db.Collection("widgets").(*fakeCollection)
	c.Seed(map[string]any{
		"s": "hello",
		"i": int64(42),
		"f": 3.14,
		"b": true,
	})
	got, err := fx.adapter.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(got.Objects) != 1 {
		t.Fatalf("expected one object, got %d", len(got.Objects))
	}
	colByName := map[string]core.SchemaColumn{}
	for _, c := range got.Objects[0].Columns {
		colByName[c.Name] = c
	}
	if got := colByName["s"].DataType; got != "BSON.String" {
		t.Errorf("s.DataType = %q, want BSON.String", got)
	}
	if got := colByName["i"].DataType; got != "BSON.Int64" {
		t.Errorf("i.DataType = %q, want BSON.Int64", got)
	}
	if got := colByName["f"].DataType; got != "BSON.Double" {
		t.Errorf("f.DataType = %q, want BSON.Double", got)
	}
	if got := colByName["b"].DataType; got != "BSON.Bool" {
		t.Errorf("b.DataType = %q, want BSON.Bool", got)
	}
}

func TestMongoDBAdapter_Introspect_MixedTypeFieldMarkedMixed(t *testing.T) {
	t.Parallel()
	fx := newIntrospectFixture(t, 0, "")
	c := fx.db.Collection("mixed").(*fakeCollection)
	c.Seed(
		map[string]any{"x": "string"},
		map[string]any{"x": int64(99)},
	)
	got, err := fx.adapter.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	cols := got.Objects[0].Columns
	if len(cols) != 1 {
		t.Fatalf("expected one column, got %d", len(cols))
	}
	if cols[0].DataType != "BSON.Mixed" {
		t.Errorf("x.DataType = %q, want BSON.Mixed", cols[0].DataType)
	}
}

func TestMongoDBAdapter_Introspect_ExplicitSchemaOverridesInference(t *testing.T) {
	t.Parallel()
	explicit := `{"users":[{"name":"_id","data_type":"BSON.ObjectID","nullable":false}]}`
	fx := newIntrospectFixture(t, 0, explicit)
	c := fx.db.Collection("users").(*fakeCollection)
	c.Seed(map[string]any{"_id": "u1", "name": "alice", "age": int64(30)})

	got, err := fx.adapter.Introspect(context.Background(), fx.conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	usersIdx := -1
	for i, o := range got.Objects {
		if o.Name == "users" {
			usersIdx = i
			break
		}
	}
	if usersIdx == -1 {
		t.Fatal("users object missing")
	}
	cols := got.Objects[usersIdx].Columns

	if len(cols) != 1 || cols[0].Name != "_id" || cols[0].DataType != "BSON.ObjectID" {
		t.Errorf("explicit schema not honoured: cols = %+v", cols)
	}
}

func TestMongoDBAdapter_Introspect_WrongConnectionType_InternalError(t *testing.T) {
	t.Parallel()
	fx := newIntrospectFixture(t, 0, "")
	_, err := fx.adapter.Introspect(context.Background(), wrongConn{})
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("want INTERNAL_ERROR, got %v", err)
	}
}

func TestMongoDBAdapter_Introspect_ListCollectionsError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	fx := newIntrospectFixture(t, 0, "")
	fx.db.ListCollectionsErr = &mongoCodedErr{code: 13, msg: "Unauthorized"}
	_, err := fx.adapter.Introspect(context.Background(), fx.conn)
	if err == nil {
		t.Fatal("expected error from lister")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}

	if ce.Code == core.OK {
		t.Errorf("err code must not be OK; got %v", ce.Code)
	}
}

func columnNames(cols []core.SchemaColumn) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	sort.Strings(out)
	return out
}

func sliceContainsAll(haystack, needles []string) bool {
	have := map[string]bool{}
	for _, h := range haystack {
		have[h] = true
	}
	for _, n := range needles {
		if !have[n] {
			return false
		}
	}
	return true
}
