package snowflake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type SnowflakeAdapter struct {
	*base.WarehouseAdapter

	driver Driver
	config Config

	ops      *ops
	cost     *costEstimator
	resume   *resumeDetector
	warnings []string

	connSeq atomic.Uint64

	gate          *policy.Gate
	policyService *policy.Service
	policyCaller  policy.Caller
	policySource  string
}

type AdapterOption func(*SnowflakeAdapter)

// Without an observer, WAREHOUSE_RESUMED events are dropped.
func WithObserver(o base.Observer) AdapterOption {
	return func(a *SnowflakeAdapter) {
		a.resume = newResumeDetector(o)
		a.ops.probe = a.resume
	}
}

func WithPolicyGate(g *policy.Gate) AdapterOption {
	return func(a *SnowflakeAdapter) { a.gate = g }
}

func WithPolicyService(s *policy.Service) AdapterOption {
	return func(a *SnowflakeAdapter) { a.policyService = s }
}

func WithPolicyCaller(c policy.Caller) AdapterOption {
	return func(a *SnowflakeAdapter) { a.policyCaller = c }
}

func WithPolicySource(source string) AdapterOption {
	return func(a *SnowflakeAdapter) { a.policySource = source }
}

func NewAdapter(b *base.BaseAdapter, drv Driver, cfg Config, opts ...AdapterOption) (*SnowflakeAdapter, error) {
	if b == nil {
		return nil, fmt.Errorf("snowflake: NewAdapter requires non-nil BaseAdapter")
	}
	if drv == nil {
		return nil, fmt.Errorf("snowflake: NewAdapter requires non-nil Driver")
	}
	validated, err := cfg.Validate()
	if err != nil {
		return nil, fmt.Errorf("snowflake: invalid config: %w", err)
	}

	noopResume := newResumeDetector(nil)
	jobOps, err := newOps(drv, validated, noopResume, "")
	if err != nil {
		return nil, fmt.Errorf("snowflake: build ops: %w", err)
	}
	estimator, err := newCostEstimator(drv, validated)
	if err != nil {
		return nil, fmt.Errorf("snowflake: build cost estimator: %w", err)
	}
	fetcher := &driverChunkFetcher{driver: drv}

	warehouse, err := base.NewWarehouseAdapter(b, base.Hooks{
		Submitter:    jobOps,
		Poller:       jobOps,
		Estimator:    estimator,
		Canceller:    jobOps,
		ChunkFetcher: fetcher,
	})
	if err != nil {
		return nil, fmt.Errorf("snowflake: build warehouse adapter: %w", err)
	}

	a := &SnowflakeAdapter{
		WarehouseAdapter: warehouse,
		driver:           drv,
		config:           validated,
		ops:              jobOps,
		cost:             estimator,
		resume:           noopResume,
		warnings:         validated.StartupWarnings(),
	}
	for _, opt := range opts {
		opt(a)
	}
	if a.policySource != "" {
		a.ops.source = a.policySource
	} else {
		a.ops.source = string(adapterID)
	}
	return a, nil
}

func (a *SnowflakeAdapter) StartupWarnings() []string {
	if len(a.warnings) == 0 {
		return nil
	}
	cp := make([]string, len(a.warnings))
	copy(cp, a.warnings)
	return cp
}

func (a *SnowflakeAdapter) ID() core.AdapterID { return adapterID }

func (a *SnowflakeAdapter) Version() string { return adapterVersion }

func (a *SnowflakeAdapter) Capabilities() core.Capabilities { return snowflakeCapabilities() }

func (a *SnowflakeAdapter) Connect(_ context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if cfg.Tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "snowflake_connect_tenant_required")
	}
	if cfg.SourceID == "" {
		return nil, core.New(core.INVALID_QUERY, "snowflake_connect_source_required")
	}
	seq := a.connSeq.Add(1)
	return &snConnection{id: fmt.Sprintf("sf-conn-%d", seq)}, nil
}

func (a *SnowflakeAdapter) Ping(_ context.Context, conn core.Connection) error {
	if _, err := acquireSnConn(conn); err != nil {
		return err
	}
	return nil
}

func (a *SnowflakeAdapter) HealthCheck(_ context.Context, conn core.Connection) (core.Health, error) {
	if _, err := acquireSnConn(conn); err != nil {
		return core.Health{}, err
	}
	snap := a.HealthSnapshot()
	if snap.Status == core.HealthUnspecified {
		snap.Status = core.HealthHealthy
	}
	return snap, nil
}

func (a *SnowflakeAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	c, ok := conn.(*snConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "snowflake_close_foreign_connection")
	}
	return c.Close()
}

func (a *SnowflakeAdapter) Introspect(_ context.Context, _ core.Connection) (core.Schema, error) {
	return core.Schema{}, core.New(core.FEATURE_DISABLED, "snowflake_introspect_not_implemented")
}

func (a *SnowflakeAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if _, err := acquireSnConn(conn); err != nil {
		return core.Result{}, err
	}
	if err := a.refuseUngovernedSQL(q); err != nil {
		return core.Result{}, err
	}
	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, "", q.Target, q.Projection, queryFilterKeys(q), 0)
	if !allow {
		return core.Result{}, gateErr
	}

	baseQ, err := toBaseQuery(q)
	if err != nil {
		return core.Result{}, err
	}
	runOpts := base.RunOptions{CostCap: costCapFromDirectives(directives)}

	res, err := a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		h, runErr := a.RunQuery(ctx, baseQ, runOpts)
		if runErr != nil {
			return core.Result{}, translatePreservingCore(runErr)
		}
		// drainJob applies the mandated row_filter post-fetch; a filter on a column the driver did not report fails closed.
		rowCount, bytesRead, drainErr := drainJob(ctx, h, &driverChunkFetcher{driver: a.driver}, int64(q.Limit), directives.RowFilter)
		if drainErr != nil {
			return core.Result{}, translatePreservingCore(drainErr)
		}
		return core.Result{
			AdapterID:      adapterID,
			AdapterVersion: adapterVersion,
			RowCount:       rowCount,
			BytesRead:      bytesRead,
		}, nil
	})
	if err != nil {
		return core.Result{}, err
	}
	if len(directives.RedactColumns) > 0 {
		res = res.WithRedaction(directives.RedactColumns)
	}
	return res, nil
}

func (a *SnowflakeAdapter) Mutate(_ context.Context, _ core.Connection, _ core.Mutation) (core.Result, error) {
	return core.Result{}, core.New(core.FEATURE_DISABLED, "snowflake_mutate_not_supported_v1")
}

func (a *SnowflakeAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	if _, err := acquireSnConn(conn); err != nil {
		return nil, err
	}
	if err := a.refuseUngovernedSQL(q); err != nil {
		return nil, err
	}
	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, "", q.Target, q.Projection, queryFilterKeys(q), 0)
	if !allow {
		return nil, gateErr
	}
	// An outer plane filters on these columns and strips them itself, so they stay in the projection.
	planeStrips := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})
	proj, err := base.StripProjection(q.Projection, directives.RedactColumns, planeStrips)
	if err != nil {
		return nil, err
	}
	q.Projection = proj
	baseQ, err := toBaseQuery(base.WithRowFilter(q, directives.RowFilter))
	if err != nil {
		return nil, err
	}
	var h base.JobHandle
	_, err = a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		var runErr error
		h, runErr = a.RunQuery(ctx, baseQ, base.RunOptions{CostCap: costCapFromDirectives(directives)})
		if runErr != nil {
			return core.Result{}, translatePreservingCore(runErr)
		}
		return core.Result{AdapterID: adapterID, AdapterVersion: adapterVersion}, nil
	})
	if err != nil {
		return nil, err
	}
	cr := base.NewChunkResult(h, &driverChunkFetcher{driver: a.driver}, int64(q.Limit))
	return base.DropColumns(base.NewChunkStream(cr, translatePreservingCore), directives.RedactColumns, planeStrips...)
}

func (a *SnowflakeAdapter) Transaction(_ context.Context, _ core.Connection, _ core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "snowflake_transactions_not_supported")
}

func (a *SnowflakeAdapter) Subscribe(_ context.Context, _ core.Connection, _ core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "snowflake_subscriptions_not_supported")
}

type snConnection struct {
	id        string
	closeOnce sync.Once
	closed    atomic.Bool
}

func (c *snConnection) ID() string { return c.id }

func (c *snConnection) Close() error {
	c.closeOnce.Do(func() { c.closed.Store(true) })
	return nil
}

func acquireSnConn(conn core.Connection) (*snConnection, error) {
	if conn == nil {
		return nil, core.New(core.INTERNAL_ERROR, "snowflake_nil_connection")
	}
	c, ok := conn.(*snConnection)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "snowflake_wrong_connection_type")
	}
	if c.closed.Load() {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "snowflake_connection_already_closed")
	}
	return c, nil
}

type driverChunkFetcher struct {
	driver Driver
}

func (f *driverChunkFetcher) Fetch(ctx context.Context, h base.JobHandle, cursor string) (base.Chunk, error) {
	jh, err := assertJobHandle(h)
	if err != nil {
		return base.Chunk{}, err
	}
	chunk, err := f.driver.FetchChunk(ctx, jh, cursor)
	if err != nil {
		return base.Chunk{}, fmt.Errorf("snowflake: fetch chunk: %w", err)
	}
	return chunk, nil
}

var sqlDialect = base.WarehouseDialect{
	Quote:         '"',
	UpperUnquoted: true,
	Regex:         func(f string) string { return "REGEXP_INSTR(" + f + ", ?) > 0" },
}

func structuredBaseQuery(q core.Query) (base.Query, error) {
	sql, args, err := base.BuildWarehouseSelect(q, sqlDialect)
	if err != nil {
		return base.Query{}, err
	}
	params := make([]core.Parameter, len(args))
	for i, v := range args {
		params[i] = core.Parameter{Value: v}
	}
	return base.Query{SQL: sql, Parameters: params}, nil
}

func toBaseQuery(q core.Query) (base.Query, error) {
	sql := q.Cursor
	if sql == "" {
		return structuredBaseQuery(q)
	}
	// Pre-rendered SQL cannot be safely wrapped, so a filter the gate checked would never run.
	if q.Filter.Root.Op != core.FilterOpUnspecified {
		return base.Query{}, core.New(core.INVALID_QUERY, "snowflake_filter_with_prerendered_sql_not_supported")
	}
	params := make([]core.Parameter, 0, len(q.Parameters))
	for name, v := range q.Parameters {
		raw, _ := core.UnwrapPlaintext(v)
		params = append(params, core.Parameter{
			Name:  name,
			Value: raw,
			Kind:  v.Kind(),
		})
	}
	return base.Query{
		SQL:        sql,
		Parameters: params,
	}, nil
}

// A zero rowFilter takes the unfiltered fast path; a mandated rowFilter buffers rows through applyRowFilter, which fails closed.
func drainJob(ctx context.Context, h base.JobHandle, fetcher base.ChunkFetcher, limit int64, rowFilter core.FilterDoc) (int64, int64, error) {
	cr := base.NewChunkResult(h, fetcher, limit)
	if cr == nil {
		return 0, 0, nil
	}
	defer func() { _ = cr.Close() }()

	filtering := rowFilter.Root.Op != core.FilterOpUnspecified
	var (
		drainErr error
		rows     []core.Row
	)
	for {
		row, err := cr.Next(ctx)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				drainErr = err
			}
			break
		}
		if filtering {
			rows = append(rows, row)
		}
	}
	if drainErr != nil {
		return 0, 0, drainErr
	}
	rowCount, bytesRead, _ := cr.Stats()
	if !filtering {
		return rowCount, bytesRead, nil
	}
	matched, err := applyRowFilter(ctx, rowFilter, cr.Columns(), rows)
	if err != nil {
		return 0, 0, err
	}
	return matched, bytesRead, nil
}

func snowflakeCapabilities() core.Capabilities {
	return core.Capabilities{
		SupportsAsyncQuery:    true,
		SupportsStreaming:     true,
		SupportsAggregation:   true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		ConsistencyModel:      core.ConsistencyEventual,
	}
}

func translatePreservingCore(err error) error {
	if err == nil {
		return nil
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}
	return Translate(err)
}

var _ core.Adapter = (*SnowflakeAdapter)(nil)
