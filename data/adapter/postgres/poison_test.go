package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestPostgres_Poison_EvictsConnOnAdminShutdown(t *testing.T) {
	t.Parallel()

	const testPID = uint32(9001)
	const threshold = 3

	poisonErr := &fakePgError{state: "57P01"}

	sc := &scriptableConn{
		pid:      testPID,
		queryErr: poisonErr,
	}

	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return sc },
	}

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
		base.WithPoisonThreshold(threshold),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	RegisterPoisonHooks(a)

	pc := connectAndGet(t, a)

	a.pidByConnID.Store(pc.id, testPID)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "t",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	for i := 0; i < threshold; i++ {
		_, _ = a.Query(context.Background(), pc, q)
	}

	if !drv.wasCancelledWith(testPID) {
		t.Errorf("expected Driver.Cancel with pid=%d after %d poison errors; got cancels: %v",
			testPID, threshold, drv.cancelPIDs)
	}
}

func TestPostgres_Poison_EvictsConnOnAuthExpired(t *testing.T) {
	t.Parallel()

	const testPID = uint32(9002)
	const threshold = 3

	poisonErr := &fakePgError{state: "28000"}

	sc := &scriptableConn{
		pid:      testPID,
		queryErr: poisonErr,
	}

	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return sc },
	}

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
		base.WithPoisonThreshold(threshold),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	RegisterPoisonHooks(a)

	pc := connectAndGet(t, a)
	a.pidByConnID.Store(pc.id, testPID)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "t",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	for i := 0; i < threshold; i++ {
		_, _ = a.Query(context.Background(), pc, q)
	}

	if !drv.wasCancelledWith(testPID) {
		t.Errorf("expected Driver.Cancel with pid=%d after %d auth-expired errors; got cancels: %v",
			testPID, threshold, drv.cancelPIDs)
	}
}

func TestPoisonClassifier_ConnectionExceptionPoisoned(t *testing.T) {
	t.Parallel()

	err := core.Wrap(core.SOURCE_UNAVAILABLE, &fakePgError{state: "08006"})
	poisoned, _, ok := pgPoisonClassify(err)
	if !ok {
		t.Fatal("pgPoisonClassify: expected ok=true for SQLSTATE 08006")
	}
	if !poisoned {
		t.Error("pgPoisonClassify: expected poisoned=true for SQLSTATE 08xxx")
	}
}

func TestPoisonClassifier_TransactionAbortNotPoisoned(t *testing.T) {
	t.Parallel()

	err := core.Wrap(core.SOURCE_UNAVAILABLE, &fakePgError{state: "25P02"})
	poisoned, _, ok := pgPoisonClassify(err)
	if !ok {
		t.Fatal("pgPoisonClassify: expected ok=true for SQLSTATE 25P02")
	}
	if !poisoned {
		t.Error("pgPoisonClassify: expected poisoned=true for SQLSTATE 25P02")
	}
}

func TestPoisonClassifier_UnrelatedErrorNotClassified(t *testing.T) {
	t.Parallel()

	err := errors.New("ordinary error")
	_, _, ok := pgPoisonClassify(err)
	if ok {
		t.Error("pgPoisonClassify: expected ok=false for non-pg error")
	}
}
