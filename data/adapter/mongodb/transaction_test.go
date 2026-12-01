package mongodb

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMongoDBAdapter_Transaction_CommitOnNilError(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	err := fx.adapter.Transaction(context.Background(), fx.conn, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if fx.driver.client.commitCount.Load() != 1 {
		t.Errorf("commit count = %d, want 1", fx.driver.client.commitCount.Load())
	}
	if fx.driver.client.abortCount.Load() != 0 {
		t.Errorf("abort count = %d, want 0", fx.driver.client.abortCount.Load())
	}
}

func TestMongoDBAdapter_Transaction_AbortOnError(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	cause := errors.New("biz logic boom")
	err := fx.adapter.Transaction(context.Background(), fx.conn, func(_ context.Context, _ core.Connection) error {
		return cause
	})
	if err == nil {
		t.Fatal("Transaction must surface the closure's error")
	}
	if !errors.Is(err, cause) {
		t.Errorf("err does not wrap cause: %v", err)
	}
	if fx.driver.client.commitCount.Load() != 0 {
		t.Errorf("commit count = %d, want 0 on error", fx.driver.client.commitCount.Load())
	}
	if fx.driver.client.abortCount.Load() != 1 {
		t.Errorf("abort count = %d, want 1", fx.driver.client.abortCount.Load())
	}
}

func TestMongoDBAdapter_Transaction_AppliesReadConcernSnapshotAndWriteConcernMajority(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	_ = fx.adapter.Transaction(context.Background(), fx.conn, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	opts := fx.driver.client.lastTxnOpts
	if opts.ReadConcern != "snapshot" {
		t.Errorf("ReadConcern = %q, want snapshot", opts.ReadConcern)
	}
	if opts.WriteConcern != "majority" {
		t.Errorf("WriteConcern = %q, want majority", opts.WriteConcern)
	}
}

func TestMongoDBAdapter_Transaction_ReadOnlyConfig_RejectsMutateInside(t *testing.T) {
	t.Parallel()
	drv := &fakeDriver{}
	a, err := NewMongoDBAdapter(drv, &queryNoopObserver{}, &queryNoopSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s",
		Options: map[string]string{
			"host":              "127.0.0.1",
			"database":          "appdb",
			"statement_timeout": "20s",
			"read_only":         "true",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	terr := a.Transaction(context.Background(), conn, func(ctx context.Context, txnConn core.Connection) error {
		_, mErr := a.Mutate(ctx, txnConn, core.Mutation{
			Source: "s", Verb: core.MutationVerbInsert, Target: "x",
			IdempotencyKey: "ik",
			Record:         map[string]core.FilterValue{"a": core.NewInt64FilterValue(1)},
		})
		return mErr
	})
	if terr == nil {
		t.Fatal("Mutate inside a read-only txn must be denied")
	}
	var ce *core.Error
	if !errors.As(terr, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Errorf("want PERMISSION_DENIED, got %v", terr)
	}
}

func TestMongoDBAdapter_Transaction_WrongConnectionType_InternalError(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	err := fx.adapter.Transaction(context.Background(), wrongConn{}, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("want INTERNAL_ERROR, got %v", err)
	}
}

func TestMongoDBAdapter_Transaction_ClosureCtxCarriesSession(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t)
	var bound any
	err := fx.adapter.Transaction(context.Background(), fx.conn, func(ctx context.Context, _ core.Connection) error {
		bound = ctx.Value(fakeSessionKey{})
		return nil
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if _, ok := bound.(*fakeSession); !ok {
		t.Fatal("closure ctx must carry the transaction session, or its ops run outside the transaction")
	}
}
