package postgres

import (
	"context"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestPostgres_Admission_RateLimitedWhenSaturated(t *testing.T) {
	t.Parallel()

	const maxInFlight = 3

	unblock := make(chan struct{})

	blockingQueryConn := &blockingAdmissionConn{unblock: unblock}

	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return &blockingQueryConn.scriptableConn },
	}

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),

		base.WithConnPoolSize(maxInFlight+10),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}

	cfg := PgConfig{
		Host:        "localhost",
		Port:        5432,
		Database:    "db",
		MaxInFlight: maxInFlight,
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	conns := make([]*pgConnection, maxInFlight)
	for i := range conns {
		conns[i] = connectAndGet(t, a)

		conns[i].driverConn = blockingQueryConn
	}

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "events",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	started := make(chan struct{}, maxInFlight)

	var wg sync.WaitGroup
	for i := 0; i < maxInFlight; i++ {
		wg.Add(1)
		go func(pc *pgConnection) {
			defer wg.Done()

			started <- struct{}{}
			_, _ = a.Query(context.Background(), pc, q)
		}(conns[i])
	}

	for i := 0; i < maxInFlight; i++ {
		<-started
	}

	for {
		if a.admission.InFlight() == maxInFlight {
			break
		}
	}

	extraConn := connectAndGet(t, a)
	extraConn.driverConn = blockingQueryConn

	_, err = a.Query(context.Background(), extraConn, q)
	if err == nil {
		t.Fatal("Query: expected RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("Query: code = %v, want RATE_LIMITED", ce.Code)
	}

	close(unblock)
	wg.Wait()
}

func TestPostgres_GoroutinePool_SizedFromConnPool(t *testing.T) {
	t.Parallel()

	const poolSize = 8
	const wantCapacity = poolSize * 4

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
		base.WithConnPoolSize(poolSize),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
		PoolSize: poolSize,
	}
	a, err := NewPostgresAdapter(b, &fakeDriver{}, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	got := a.Pool().Capacity()
	if got != wantCapacity {
		t.Errorf("Pool.Capacity() = %d, want %d (4 × PoolSize=%d)", got, wantCapacity, poolSize)
	}
}

type blockingAdmissionConn struct {
	scriptableConn
	unblock <-chan struct{}
}

func (c *blockingAdmissionConn) Query(ctx context.Context, sql string, args []any) (Rows, error) {
	c.mu.Lock()
	c.querySQLs = append(c.querySQLs, sql)
	c.mu.Unlock()

	select {
	case <-c.unblock:
	case <-ctx.Done():
	}
	return &fakeRows{}, nil
}
