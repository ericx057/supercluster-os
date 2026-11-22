package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type aggFixture struct {
	adapter *MongoDBAdapter
	db      *fakeDatabase
	coll    *fakeCollection
	conn    core.Connection
}

func newAggFixture(t *testing.T, narrow *base.AggregationWhitelist) *aggFixture {
	t.Helper()
	drv := &fakeDriver{}
	var opts []AdapterOption
	if narrow != nil {
		opts = append(opts, WithAggregationWhitelist(narrow))
	}
	a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{}, opts...)
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s",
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
	return &aggFixture{adapter: a, db: db, coll: coll, conn: conn}
}

func TestMongoDBAdapter_Aggregate_HappyPath_MatchStage(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)
	fx.coll.Seed(map[string]any{"id": 1}, map[string]any{"id": 2})

	agg := core.Aggregation{
		Source: "s", Target: "orders",
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpMatch, Values: map[string]core.FilterValue{
				"tenant": core.NewStringFilterValue("acme"),
			}},
			{Op: core.AggregationOpLimit, N: 10},
		},
		Deadline: 0,
	}
	got, err := fx.adapter.Aggregate(context.Background(), fx.conn, agg)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if got.RowCount != 2 {
		t.Errorf("RowCount = %d, want 2 (seeded docs)", got.RowCount)
	}
	tape := fx.db.Tape()
	if len(tape) != 1 || tape[0].Kind != "Aggregate" {
		t.Fatalf("expected one Aggregate op, got %+v", tape)
	}
	if tape[0].AggOpts.MaxTime != 20*time.Second {
		t.Errorf("MaxTime = %v, want 20s", tape[0].AggOpts.MaxTime)
	}
	if len(tape[0].Pipeline) != 2 {
		t.Errorf("Pipeline len = %d, want 2", len(tape[0].Pipeline))
	}
}

func TestMongoDBAdapter_Aggregate_WhitelistBlocksStage_PermissionDenied(t *testing.T) {
	t.Parallel()
	narrow := base.NewAggregationWhitelist(core.AggregationOpMatch)
	fx := newAggFixture(t, narrow)
	agg := core.Aggregation{
		Source: "s", Target: "orders",
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpMatch},
			{Op: core.AggregationOpGroup, Field: "category", Values: map[string]core.FilterValue{
				"count": core.NewBoolFilterValue(true),
			}},
		},
	}
	_, err := fx.adapter.Aggregate(context.Background(), fx.conn, agg)
	if err == nil {
		t.Fatal("Group blocked by whitelist must be rejected")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Errorf("want PERMISSION_DENIED, got %v", err)
	}

	if len(fx.db.Tape()) != 0 {
		t.Errorf("tape recorded ops after whitelist block: %+v", fx.db.Tape())
	}
}

func TestMongoDBAdapter_Aggregate_EmptyTarget_InvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)
	agg := core.Aggregation{Source: "s", Target: "", Stages: []core.AggregationStage{
		{Op: core.AggregationOpMatch},
	}}
	_, err := fx.adapter.Aggregate(context.Background(), fx.conn, agg)
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestMongoDBAdapter_Aggregate_EmptyPipeline_PassesAsNoOp(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)
	fx.coll.Seed(map[string]any{"id": 1})
	agg := core.Aggregation{Source: "s", Target: "orders", Stages: nil}
	got, err := fx.adapter.Aggregate(context.Background(), fx.conn, agg)
	if err != nil {
		t.Fatalf("empty pipeline must pass: %v", err)
	}
	if got.AdapterID != "mongodb" {
		t.Errorf("AdapterID = %q, want mongodb", got.AdapterID)
	}
}

func TestMongoDBAdapter_Aggregate_WrongConnectionType_InternalError(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)
	_, err := fx.adapter.Aggregate(context.Background(), wrongConn{}, core.Aggregation{
		Source: "s", Target: "orders",
		Stages: []core.AggregationStage{{Op: core.AggregationOpMatch}},
	})
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("want INTERNAL_ERROR, got %v", err)
	}
}

func TestMongoDBAdapter_Aggregate_DriverError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)
	fx.coll.AggErr = &mongoCodedErr{code: 50, msg: "MaxTimeMSExpired"}
	_, err := fx.adapter.Aggregate(context.Background(), fx.conn, core.Aggregation{
		Source: "s", Target: "orders",
		Stages: []core.AggregationStage{{Op: core.AggregationOpMatch}},
	})
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("want QUERY_TIMEOUT, got %v", ce.Code)
	}
}

func TestMongoDBAdapter_Aggregate_DeadlineShorterWins(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)
	agg := core.Aggregation{
		Source: "s", Target: "orders",
		Stages:   []core.AggregationStage{{Op: core.AggregationOpMatch}},
		Deadline: 750 * time.Millisecond,
	}
	_, err := fx.adapter.Aggregate(context.Background(), fx.conn, agg)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	tape := fx.db.Tape()
	if tape[0].AggOpts.MaxTime != 750*time.Millisecond {
		t.Errorf("MaxTime = %v, want 750ms", tape[0].AggOpts.MaxTime)
	}
}

func TestMongoDBAdapter_Aggregate_SatisfiesAggregatorInterface(t *testing.T) {
	t.Parallel()
	fx := newAggFixture(t, nil)

	var _ core.Aggregator = fx.adapter
}
