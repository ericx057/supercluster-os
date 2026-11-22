package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type mutateFixture struct {
	adapter *MongoDBAdapter
	driver  *fakeDriver
	db      *fakeDatabase
	coll    *fakeCollection
	conn    core.Connection
}

func newMutateFixture(t *testing.T) *mutateFixture {
	t.Helper()
	drv := &fakeDriver{}
	a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:   "t",
		SourceID: "s",
		Options: map[string]string{
			"host":              "127.0.0.1",
			"database":          "appdb",
			"statement_timeout": "20s",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	db := drv.client.Database("appdb").(*fakeDatabase)
	coll := db.Collection("orders").(*fakeCollection)
	return &mutateFixture{adapter: a, driver: drv, db: db, coll: coll, conn: conn}
}

func makeInsert(target string) core.Mutation {
	return core.Mutation{
		Source:         "s",
		Verb:           core.MutationVerbInsert,
		Target:         target,
		IdempotencyKey: "ik-1",
		Record: map[string]core.FilterValue{
			"_id":  core.NewStringFilterValue("order-1"),
			"amt":  core.NewInt64FilterValue(99),
			"paid": core.NewBoolFilterValue(true),
		},
	}
}

func makeFilterFor(field string, val core.FilterValue) core.FilterDoc {
	return core.FilterDoc{
		Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  field,
			Values: []core.FilterValue{val},
		},
	}
}

func TestMongoDBAdapter_Mutate_Insert_HappyPath(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	got, err := fx.adapter.Mutate(context.Background(), fx.conn, makeInsert("orders"))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if got.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", got.RowCount)
	}
	if got.AdapterID != "mongodb" {
		t.Errorf("AdapterID = %q, want mongodb", got.AdapterID)
	}
	tape := fx.db.Tape()
	if len(tape) != 1 || tape[0].Kind != "InsertOne" {
		t.Fatalf("expected one InsertOne op, got %+v", tape)
	}
	if tape[0].Document["amt"] != int64(99) {
		t.Errorf("Document[amt] = %v, want 99 (FilterValue unwrapped)", tape[0].Document["amt"])
	}
	if tape[0].WriteOpts.MaxTime != 20*time.Second {
		t.Errorf("MaxTime = %v, want 20s", tape[0].WriteOpts.MaxTime)
	}
}

func TestMongoDBAdapter_Mutate_Update_HappyPath(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := core.Mutation{
		Source: "s", Verb: core.MutationVerbUpdate, Target: "orders",
		IdempotencyKey: "ik-2",
		Record: map[string]core.FilterValue{
			"paid": core.NewBoolFilterValue(true),
		},
		Conditions: makeFilterFor("_id", core.NewStringFilterValue("order-1")),
	}
	got, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if got.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1 (matched+modified)", got.RowCount)
	}
	tape := fx.db.Tape()
	if tape[0].Kind != "UpdateOne" {
		t.Fatalf("expected UpdateOne, got %+v", tape)
	}

	set, ok := tape[0].Update["$set"].(map[string]any)
	if !ok {
		t.Fatalf("expected Update to wrap in $set: %v", tape[0].Update)
	}
	if set["paid"] != true {
		t.Errorf("$set[paid] = %v, want true", set["paid"])
	}

	if tape[0].Filter["_id"] != "order-1" {
		t.Errorf("Filter[_id] = %v, want \"order-1\"", tape[0].Filter["_id"])
	}
}

func TestMongoDBAdapter_Mutate_Upsert_UsesReplaceOneWithUpsertTrue(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := core.Mutation{
		Source: "s", Verb: core.MutationVerbUpsert, Target: "orders",
		IdempotencyKey: "ik-3",
		Record: map[string]core.FilterValue{
			"_id":  core.NewStringFilterValue("order-7"),
			"paid": core.NewBoolFilterValue(false),
		},
		Conditions: makeFilterFor("_id", core.NewStringFilterValue("order-7")),
	}
	_, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	tape := fx.db.Tape()
	if tape[0].Kind != "ReplaceOne" {
		t.Fatalf("expected ReplaceOne, got %s", tape[0].Kind)
	}
	if !tape[0].WriteOpts.Upsert {
		t.Error("Upsert flag must be true on ReplaceOne for verb=Upsert")
	}
	if tape[0].Document["paid"] != false {
		t.Errorf("replacement[paid] = %v, want false", tape[0].Document["paid"])
	}
}

func TestMongoDBAdapter_Mutate_Delete_HappyPath(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := core.Mutation{
		Source: "s", Verb: core.MutationVerbDelete, Target: "orders",
		IdempotencyKey: "ik-4",
		Conditions:     makeFilterFor("_id", core.NewStringFilterValue("order-1")),
	}
	got, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if got.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1 (DeletedCount)", got.RowCount)
	}
	tape := fx.db.Tape()
	if tape[0].Kind != "DeleteOne" {
		t.Fatalf("expected DeleteOne, got %s", tape[0].Kind)
	}
	if tape[0].Filter["_id"] != "order-1" {
		t.Errorf("Filter[_id] = %v, want \"order-1\"", tape[0].Filter["_id"])
	}
}

func TestMongoDBAdapter_Mutate_MissingIdempotencyKey_InvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := makeInsert("orders")
	m.IdempotencyKey = ""
	_, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	if err == nil {
		t.Fatal("missing IdempotencyKey must be rejected")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestMongoDBAdapter_Mutate_EmptyTarget_InvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := makeInsert("")
	_, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestMongoDBAdapter_Mutate_UnknownVerb_InvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := core.Mutation{
		Source: "s", Verb: core.MutationVerbUnspecified, Target: "orders",
		IdempotencyKey: "ik-x",
	}
	_, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestMongoDBAdapter_Mutate_WrongConnectionType_InternalError(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	_, err := fx.adapter.Mutate(context.Background(), wrongConn{}, makeInsert("orders"))
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("want INTERNAL_ERROR, got %v", err)
	}
}

func TestMongoDBAdapter_Mutate_DriverError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	fx.coll.InsertErr = &mongoCodedErr{code: 11000, msg: "E11000 duplicate key"}
	_, err := fx.adapter.Mutate(context.Background(), fx.conn, makeInsert("orders"))
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}

	if ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", ce.Code)
	}
}

func TestMongoDBAdapter_Mutate_DeadlineShorterThanStatementTimeoutWins(t *testing.T) {
	t.Parallel()
	fx := newMutateFixture(t)
	m := makeInsert("orders")
	m.Deadline = 500 * time.Millisecond
	_, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	tape := fx.db.Tape()
	if tape[0].WriteOpts.MaxTime != 500*time.Millisecond {
		t.Errorf("MaxTime = %v, want 500ms", tape[0].WriteOpts.MaxTime)
	}
}

func TestMongoDBAdapter_Mutate_NoConditions_Rejected(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		verb core.MutationVerb
	}{
		{"update", core.MutationVerbUpdate},
		{"upsert", core.MutationVerbUpsert},
		{"delete", core.MutationVerbDelete},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := newMutateFixture(t)
			m := core.Mutation{
				Source: "s", Verb: tc.verb, Target: "orders",
				IdempotencyKey: "ik-5",
				Record:         map[string]core.FilterValue{"paid": core.NewBoolFilterValue(true)},
			}
			_, err := fx.adapter.Mutate(context.Background(), fx.conn, m)
			var ce *core.Error
			if err == nil || !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("empty-conditions %s must be rejected with INVALID_QUERY, got %v", tc.name, err)
			}
			if tape := fx.db.Tape(); len(tape) != 0 {
				t.Errorf("no driver op expected for rejected mutation, got %+v", tape)
			}
		})
	}
}
