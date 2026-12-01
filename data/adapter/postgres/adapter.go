package postgres

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

var pgConnectionClosed = core.New(core.SOURCE_UNAVAILABLE, "connection_already_closed")

const (
	adapterVersion      = "1.0.0"
	streamThresholdRows = 1000
)

type PostgresAdapter struct {
	*base.RelationalAdapter
	drv           Driver
	cfg           PgConfig
	pidByConnID   sync.Map
	connSeq       atomic.Uint64
	admission     *pgAdmission
	poisonEvictor *pgEvictor
	gate          *policy.Gate
	// The Gate strips row_filter/redact_columns from its Decision, so the adapter re-resolves them here.
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
}

type pgConnection struct {
	id         string
	driverConn Conn
	adapter    *PostgresAdapter
	closedMu   sync.Mutex
	closed     bool
}

func (c *pgConnection) ID() string { return c.id }

func (c *pgConnection) Close() error {
	c.closedMu.Lock()
	alreadyClosed := c.closed
	c.closed = true
	c.closedMu.Unlock()
	if alreadyClosed {
		return nil
	}
	c.adapter.pidByConnID.Delete(c.id)
	c.driverConn.Release()
	c.adapter.RelationalAdapter.PrepStmts().DropConn(c.id)
	return nil
}

func (c *pgConnection) isClosed() bool {
	c.closedMu.Lock()
	defer c.closedMu.Unlock()
	return c.closed
}

type relDriver struct {
	drv Driver
}

func (rd relDriver) BeginTx(ctx context.Context, conn core.Connection, opts base.TxnOptions) (base.RelationalTx, error) {
	pc, ok := conn.(*pgConnection)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "reldriver_wrong_connection_type")
	}
	tx, err := pc.driverConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}

	isoLevel := opts.Isolation
	if isoLevel == base.IsoDefault {
		isoLevel = base.IsoReadCommitted
	}
	// Postgres honours SET TRANSACTION issued after BEGIN, before the first statement.
	isoSQL := fmt.Sprintf("SET TRANSACTION ISOLATION LEVEL %s", isolationSQL(isoLevel))
	if _, execErr := tx.Exec(ctx, isoSQL, nil); execErr != nil {
		_ = tx.Rollback(ctx)
		return nil, execErr
	}

	if opts.ReadOnly {
		if _, execErr := tx.Exec(ctx, "SET TRANSACTION READ ONLY", nil); execErr != nil {
			_ = tx.Rollback(ctx)
			return nil, execErr
		}
	}

	return &pgTx{tx: tx}, nil
}

type pgTx struct {
	tx Tx
}

func (t *pgTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t *pgTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

type AdapterOption func(*PostgresAdapter)

func WithPolicyGate(g *policy.Gate) AdapterOption {
	return func(a *PostgresAdapter) { a.gate = g }
}

func WithPolicyService(s *policy.Service) AdapterOption {
	return func(a *PostgresAdapter) { a.policyService = s }
}

func WithPolicyCaller(c policy.Caller) AdapterOption {
	return func(a *PostgresAdapter) { a.policyCaller = c }
}

func WithPolicySource(source string) AdapterOption {
	return func(a *PostgresAdapter) { a.policySource = source }
}

func NewPostgresAdapter(b *base.BaseAdapter, drv Driver, cfg PgConfig, opts ...AdapterOption) (*PostgresAdapter, error) {
	if b == nil {
		return nil, fmt.Errorf("postgres: NewPostgresAdapter requires non-nil BaseAdapter")
	}
	if drv == nil {
		return nil, fmt.Errorf("postgres: NewPostgresAdapter requires non-nil Driver")
	}

	a := &PostgresAdapter{
		drv: drv,
		cfg: cfg,
	}

	RegisterTranslators(b.ErrMap())

	killFn := NewKillFunc(drv, func(connID string) (uint32, bool) {
		v, ok := a.pidByConnID.Load(connID)
		if !ok {
			return 0, false
		}
		pid, ok := v.(uint32)
		return pid, ok
	})

	r := base.NewRelationalAdapter(
		b,
		relDriver{drv: drv},
		base.WithDefaultIsolation(base.IsoReadCommitted),
		base.WithStreamThreshold(streamThresholdRows),
		base.WithCancelHook(killFn),
	)
	if r == nil {
		return nil, fmt.Errorf("postgres: NewRelationalAdapter returned nil")
	}

	a.RelationalAdapter = r

	a.admission = newPgAdmission(cfg.MaxInFlight)

	for _, opt := range opts {
		opt(a)
	}

	return a, nil
}

func (a *PostgresAdapter) ID() core.AdapterID { return "postgres" }

func (a *PostgresAdapter) Version() string { return adapterVersion }

func (a *PostgresAdapter) Capabilities() core.Capabilities { return Capabilities() }

func (a *PostgresAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "empty_tenant")
	}
	var result core.Connection
	err := a.WrapConnect(ctx, cfg.SourceID, func(ctx context.Context) error {
		conn, err := a.drv.Acquire(ctx)
		if err != nil {
			return err
		}
		seq := a.connSeq.Add(1)
		id := fmt.Sprintf("pg-conn-%d", seq)
		pc := &pgConnection{
			id:         id,
			driverConn: conn,
			adapter:    a,
		}

		a.pidByConnID.Store(id, conn.PID())
		result = pc
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (a *PostgresAdapter) Ping(ctx context.Context, conn core.Connection) error {
	return a.WrapPing(ctx, sourceFromConn(conn), func(ctx context.Context) error {
		return nil
	})
}

func (a *PostgresAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	h, err := a.WrapHealthCheck(ctx, sourceFromConn(conn), func(ctx context.Context) (*core.Health, error) {
		return nil, nil
	})
	if err != nil {
		return core.Health{}, err
	}
	if h == nil {
		return core.Health{}, nil
	}
	return *h, nil
}

func (a *PostgresAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *PostgresAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	allow, _, gateErr := a.runGate(ctx, policy.VerbIntrospect, "", "", nil, nil, 0, 0)
	if !allow {
		return core.Schema{}, gateErr
	}
	pc, err := acquirePgConn(conn)
	if err != nil {
		return core.Schema{}, err
	}
	return runPgIntrospect(ctx, pc, a)
}

func (a *PostgresAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, "", q.Target, q.Projection, queryFilterKeys(q), 0, 0)
	if !allow {
		return core.Result{}, gateErr
	}

	outerPlaneStrips := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})
	projection, projErr := base.StripProjection(q.Projection, directives.RedactColumns, outerPlaneStrips)
	if projErr != nil {
		return core.Result{}, projErr
	}
	q.Projection = projection
	q = mergeRowFilter(q, directives.RowFilter)

	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	res, err := a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		return execQuery(ctx, conn, q, a)
	})
	if err != nil {
		return res, err
	}
	if len(directives.RedactColumns) > 0 {
		res = res.WithRedaction(directives.RedactColumns)
	}
	return res, nil
}

func (a *PostgresAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	verb := policy.VerbWrite
	if m.Verb == core.MutationVerbDelete {
		verb = policy.VerbDelete
	}
	allow, _, gateErr := a.runGate(ctx, verb, "", m.Target, recordColumns(m.Record), mutationConditionKeys(m), 0, 0)
	if !allow {
		return core.Result{}, gateErr
	}

	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	return a.WrapMutate(ctx, m, func(ctx context.Context) (core.Result, error) {
		return execMutate(ctx, conn, m, a)
	})
}

func (a *PostgresAdapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions_not_supported")
}

func sourceFromConn(conn core.Connection) string {
	if conn == nil {
		return ""
	}
	return conn.ID()
}

func (a *PostgresAdapter) statementTimeoutMS() int64 {
	ms := a.cfg.StatementTimeout.Milliseconds()
	if ms < 1 {
		return defaultStatementTimeout.Milliseconds()
	}
	return ms
}

func (a *PostgresAdapter) setStatementTimeout(ctx context.Context, driverConn Conn) error {
	ms := a.statementTimeoutMS()
	sql := fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", ms)
	_, err := driverConn.Exec(ctx, sql, nil)
	return err
}

func acquirePgConn(conn core.Connection) (*pgConnection, error) {
	pc, ok := conn.(*pgConnection)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "wrong_connection_type")
	}
	if pc.isClosed() {
		return nil, pgConnectionClosed
	}
	return pc, nil
}
