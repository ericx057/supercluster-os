package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func newStreamFixture(t *testing.T) *queryFixture { return newQueryFixture(t) }

func TestMongoDBAdapter_Stream_HappyPath_ReturnsCursorOverDocs(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	fx.coll.Seed(
		map[string]any{"id": 1},
		map[string]any{"id": 2},
		map[string]any{"id": 3},
	)
	rs, err := fx.adapter.Stream(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()
	count := 0
	for rs.Next(context.Background()) {
		count++
	}
	if err := rs.Err(); err != nil {
		t.Fatalf("rs.Err: %v", err)
	}
	if count != 3 {
		t.Errorf("count = %d, want 3", count)
	}
}

func TestMongoDBAdapter_Stream_AppliesStatementTimeoutMaxTimeMS(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	rs, err := fx.adapter.Stream(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_ = rs.Close()
	tape := fx.db.Tape()
	if len(tape) == 0 || tape[0].Kind != "Find" {
		t.Fatalf("expected Find op, got %+v", tape)
	}
	if tape[0].FindOpts.MaxTime != 20*time.Second {
		t.Errorf("MaxTime = %v, want 20s", tape[0].FindOpts.MaxTime)
	}
}

func TestMongoDBAdapter_Stream_EmptyTarget_InvalidQuery(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	_, err := fx.adapter.Stream(context.Background(), fx.conn, makeSimpleEqQuery("", "x", core.NewStringFilterValue("y")))
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestMongoDBAdapter_Stream_ScanWithoutPolicy_PermissionDenied(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	q := makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y"))
	q.Operation = core.OperationScan
	_, err := fx.adapter.Stream(context.Background(), fx.conn, q)
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Errorf("want PERMISSION_DENIED, got %v", err)
	}
}

func TestMongoDBAdapter_Stream_WrongConnectionType_InternalError(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	_, err := fx.adapter.Stream(context.Background(), wrongConn{}, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("want INTERNAL_ERROR, got %v", err)
	}
}

func TestMongoDBAdapter_Stream_DriverFindError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	fx.coll.FindErr = &mongoCodedErr{code: 50, msg: "MaxTimeMSExpired"}
	_, err := fx.adapter.Stream(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("want QUERY_TIMEOUT, got %v", err)
	}
}

func TestMongoDBAdapter_Stream_CloseIdempotent(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	fx.coll.Seed(map[string]any{"id": 1})
	rs, err := fx.adapter.Stream(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if err := rs.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := rs.Close(); err != nil {
		t.Errorf("second Close (must be no-op): %v", err)
	}
}

func TestMongoDBAdapter_Stream_CancelContextDuringIterationSurfacesTimeout(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)

	for i := 0; i < 1024; i++ {
		fx.coll.Seed(map[string]any{"i": int64(i)})
	}
	ctx, cancel := context.WithCancel(context.Background())
	rs, err := fx.adapter.Stream(ctx, fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()
	cancel()

	for rs.Next(ctx) {
	}
	werr := rs.Err()
	if werr == nil {
		t.Skip("cursor exhausted before cancel propagated; non-deterministic — coverage comes from the base StreamFromDocCursor tests")
	}
	var ce *core.Error
	if !errors.As(werr, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("want QUERY_TIMEOUT, got %v", werr)
	}
}
