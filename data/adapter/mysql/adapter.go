package mysql

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	adapterVersion      = "0.1.0"
	streamThresholdRows = 1000
)

type MySQLAdapter struct {
	*base.RelationalAdapter
	drv           Driver
	cfg           MyConfig
	poolMu        sync.RWMutex
	pool          Pool
	connIDMap     sync.Map
	connSeq       atomic.Uint64
	admission     *myAdmission
	poisonEvictor *myEvictor
}

type myConnection struct {
	id         string
	driverConn Conn
	adapter    *MySQLAdapter
	closedMu   sync.Mutex
	closed     bool
}

func (c *myConnection) ID() string { return c.id }

func (c *myConnection) Close() error {
	c.closedMu.Lock()
	alreadyClosed := c.closed
	c.closed = true
	c.closedMu.Unlock()
	if alreadyClosed {
		return nil
	}
	c.adapter.connIDMap.Delete(c.id)
	// Checkout ids are recycled; a stale cache entry would skip the next conn's PREPARE.
	c.adapter.PrepStmts().DropConn(c.id)
	return c.driverConn.Close()
}

func (c *myConnection) isClosed() bool {
	c.closedMu.Lock()
	defer c.closedMu.Unlock()
	return c.closed
}

var myConnectionClosed = core.New(core.SOURCE_UNAVAILABLE, "connection_already_closed")

type relDriver struct {
	drv Driver
}

func (rd relDriver) BeginTx(ctx context.Context, conn core.Connection, opts base.TxnOptions) (base.RelationalTx, error) {
	mc, ok := conn.(*myConnection)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "reldriver_wrong_connection_type")
	}

	tx, err := mc.driverConn.BeginTx(ctx, TxOptions{
		Isolation: translateIsolation(opts.Isolation),
		ReadOnly:  opts.ReadOnly,
	})
	if err != nil {
		return nil, err
	}

	level := opts.Isolation
	if level == base.IsoDefault {
		level = base.IsoRepeatableRead
	}

	// SET TRANSACTION takes no placeholders, so the level is spliced from a closed enum.
	isoSQL := "SET TRANSACTION ISOLATION LEVEL " + isolationSQL(level) //nolint:gosec // G201: closed-enum source
	if _, execErr := tx.ExecContext(ctx, isoSQL); execErr != nil {
		if rbErr := tx.Rollback(); rbErr != nil {
			return nil, errors.Join(execErr, fmt.Errorf("rollback after SET TRANSACTION ISOLATION LEVEL failure: %w", rbErr))
		}
		return nil, execErr
	}

	if opts.ReadOnly {
		if _, execErr := tx.ExecContext(ctx, "SET TRANSACTION READ ONLY"); execErr != nil {
			if rbErr := tx.Rollback(); rbErr != nil {
				return nil, errors.Join(execErr, fmt.Errorf("rollback after SET TRANSACTION READ ONLY failure: %w", rbErr))
			}
			return nil, execErr
		}
	}

	return &myTx{tx: tx}, nil
}

type myTx struct {
	tx Tx
}

func (t *myTx) Commit(_ context.Context) error   { return t.tx.Commit() }
func (t *myTx) Rollback(_ context.Context) error { return t.tx.Rollback() }

func translateIsolation(l base.IsolationLevel) IsolationLevel {
	switch l {
	case base.IsoReadUncommitted:
		return IsoReadUncommitted
	case base.IsoReadCommitted:
		return IsoReadCommitted
	case base.IsoRepeatableRead:
		return IsoRepeatableRead
	case base.IsoSerializable:
		return IsoSerializable
	default:
		return IsoUnspecified
	}
}

// Unknown levels fall back to MySQL's default, so they can never weaken isolation.
func isolationSQL(l base.IsolationLevel) string {
	switch l {
	case base.IsoReadUncommitted:
		return "READ UNCOMMITTED"
	case base.IsoReadCommitted:
		return "READ COMMITTED"
	case base.IsoSerializable:
		return "SERIALIZABLE"
	default:
		return "REPEATABLE READ"
	}
}

func NewMySQLAdapter(b *base.BaseAdapter, drv Driver, cfg MyConfig) (*MySQLAdapter, error) {
	if b == nil {
		return nil, fmt.Errorf("mysql: NewMySQLAdapter requires non-nil BaseAdapter")
	}
	if drv == nil {
		return nil, fmt.Errorf("mysql: NewMySQLAdapter requires non-nil Driver")
	}

	a := &MySQLAdapter{
		drv: drv,
		cfg: cfg,
	}

	RegisterTranslators(b.ErrMap())

	killFn := func(ctx context.Context, connID string) {
		_ = a.invokeKillFunc(ctx, connID)
	}

	r := base.NewRelationalAdapter(
		b,
		relDriver{drv: drv},
		base.WithDefaultIsolation(base.IsoRepeatableRead),
		base.WithStreamThreshold(streamThresholdRows),
		base.WithCancelHook(killFn),
	)
	if r == nil {
		return nil, fmt.Errorf("mysql: NewRelationalAdapter returned nil")
	}

	a.RelationalAdapter = r
	a.admission = newMyAdmission(cfg.MaxInFlight)

	return a, nil
}

func (a *MySQLAdapter) ID() core.AdapterID { return "mysql" }

func (a *MySQLAdapter) Version() string { return adapterVersion }

func (a *MySQLAdapter) Capabilities() core.Capabilities { return Capabilities() }

func (a *MySQLAdapter) DriverTag() string { return a.drv.Tag() }

func (a *MySQLAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "empty_tenant")
	}
	var result core.Connection
	err := a.WrapConnect(ctx, cfg.SourceID, func(ctx context.Context) error {
		pool, err := a.ensurePool(ctx, cfg)
		if err != nil {
			return err
		}
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		seq := a.connSeq.Add(1)
		id := "my-conn-" + strconv.FormatUint(seq, 10)

		a.connIDMap.Store(id, conn.ConnID())
		result = &myConnection{
			id:         id,
			driverConn: conn,
			adapter:    a,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (a *MySQLAdapter) ensurePool(ctx context.Context, cfg core.ConnectionConfig) (Pool, error) {
	a.poolMu.RLock()
	p := a.pool
	a.poolMu.RUnlock()
	if p != nil {
		return p, nil
	}
	a.poolMu.Lock()
	defer a.poolMu.Unlock()
	if a.pool != nil {
		return a.pool, nil
	}
	merged, err := mergeConnectConfig(a.cfg, cfg)
	if err != nil {
		return nil, err
	}
	pool, err := a.drv.Open(ctx, merged)
	if err != nil {
		return nil, err
	}
	a.pool = pool
	return pool, nil
}

func mergeConnectConfig(defaults MyConfig, cfg core.ConnectionConfig) (MyConfig, error) {
	parsed, err := ParseMyConfig(cfg)
	if err != nil {
		return MyConfig{}, err
	}

	if parsed.PoolSize == 0 && defaults.PoolSize != 0 {
		parsed.PoolSize = defaults.PoolSize
	}
	if parsed.MaxIdleConns == 0 && defaults.MaxIdleConns != 0 {
		parsed.MaxIdleConns = defaults.MaxIdleConns
	}
	if parsed.MaxLifetime == 0 && defaults.MaxLifetime != 0 {
		parsed.MaxLifetime = defaults.MaxLifetime
	}
	if parsed.IdleTimeout == 0 && defaults.IdleTimeout != 0 {
		parsed.IdleTimeout = defaults.IdleTimeout
	}
	if parsed.StatementTimeout == 0 && defaults.StatementTimeout != 0 {
		parsed.StatementTimeout = defaults.StatementTimeout
	}
	if parsed.MaxInFlight == 0 && defaults.MaxInFlight != 0 {
		parsed.MaxInFlight = defaults.MaxInFlight
	}
	if parsed.SecretRef == "" && defaults.SecretRef != "" {
		parsed.SecretRef = defaults.SecretRef
	}
	return parsed, nil
}

func (a *MySQLAdapter) Ping(ctx context.Context, conn core.Connection) error {
	mc, ok := conn.(*myConnection)
	if !ok {
		return core.New(core.INTERNAL_ERROR, "ping_wrong_connection_type")
	}
	return a.WrapPing(ctx, mc.id, func(ctx context.Context) error {
		_, err := mc.driverConn.ExecContext(ctx, "DO 1")
		return err
	})
}

func (a *MySQLAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	source := ""
	if conn != nil {
		source = conn.ID()
	}
	h, err := a.WrapHealthCheck(ctx, source, func(ctx context.Context) (*core.Health, error) {
		a.poolMu.RLock()
		pool := a.pool
		a.poolMu.RUnlock()
		if pool == nil {
			snap := a.HealthSnapshot()
			snap.Status = core.HealthUnhealthy
			if snap.Detail == nil {
				snap.Detail = map[string]string{}
			}
			snap.Detail["mysql_pool"] = "not_open"
			return &snap, nil
		}
		stat := pool.Stat()
		snap := a.HealthSnapshot()
		snap.ConnPoolUsed = int(stat.AcquiredConns)
		snap.ConnPoolMax = int(stat.MaxConns)
		if snap.Detail == nil {
			snap.Detail = map[string]string{}
		}
		snap.Detail["mysql_pool_idle"] = strconv.FormatInt(int64(stat.IdleConns), 10)
		snap.Detail["mysql_pool_total"] = strconv.FormatInt(int64(stat.TotalConns), 10)
		return &snap, nil
	})
	if err != nil {
		return core.Health{}, err
	}
	if h == nil {
		return core.Health{}, nil
	}
	return *h, nil
}

func (a *MySQLAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *MySQLAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	return a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		return execMyQuery(ctx, conn, q, a)
	})
}

func (a *MySQLAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	return a.WrapMutate(ctx, m, func(ctx context.Context) (core.Result, error) {
		return execMyMutate(ctx, conn, m, a)
	})
}

func (a *MySQLAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	mc, err := acquireMyConn(conn)
	if err != nil {
		return core.Schema{}, err
	}
	return runMyIntrospect(ctx, mc, a)
}

func (a *MySQLAdapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions_not_supported")
}

func (a *MySQLAdapter) statementTimeoutMS() int64 {
	ms := a.cfg.StatementTimeout.Milliseconds()
	if ms < 1 {
		return defaultStatementTimeout.Milliseconds()
	}
	return ms
}

func (a *MySQLAdapter) Shutdown(ctx context.Context) error {
	a.poolMu.Lock()
	pool := a.pool
	a.pool = nil
	a.poolMu.Unlock()
	a.connIDMap.Range(func(k, _ any) bool {
		a.connIDMap.Delete(k)
		return true
	})
	if pool == nil {
		return nil
	}
	return pool.Close(ctx)
}

func (a *MySQLAdapter) lookupServerConnID(checkoutID string) (uint64, bool) {
	v, ok := a.connIDMap.Load(checkoutID)
	if !ok {
		return 0, false
	}
	id, ok := v.(uint64)
	return id, ok
}

// MySQL has no in-band cancel: KILL QUERY must run on a side connection or it deadlocks.
func (a *MySQLAdapter) invokeKillFunc(ctx context.Context, checkoutID string) error {
	a.poolMu.RLock()
	pool := a.pool
	a.poolMu.RUnlock()
	if pool == nil {
		return core.New(core.SOURCE_UNAVAILABLE, "kill_pool_not_open")
	}
	serverID, ok := a.lookupServerConnID(checkoutID)
	if !ok {
		return nil
	}
	side, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = side.Close() }()
	// Bound, never interpolated, even though the id is numeric.
	if _, err := side.ExecContext(ctx, "KILL QUERY ?", serverID); err != nil {
		return err
	}
	return nil
}

var (
	_ base.RelationalDriver = relDriver{}
	_ base.RelationalTx     = (*myTx)(nil)
	_ core.Connection       = (*myConnection)(nil)
)
