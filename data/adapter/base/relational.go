package base

import "context"

// defaultRowStreamThreshold is the row count above which relational and document reads stream.
const defaultRowStreamThreshold = 1000

type RelationalAdapter struct {
	*BaseAdapter

	driver          RelationalDriver
	prepStmts       *PrepStmtRegistry
	cancel          *CancelWatcher
	defaultIso      IsolationLevel
	streamThreshold int
}

type relationalOptions struct {
	defaultIso      IsolationLevel
	streamThreshold int
	prepStmtCap     int
	killFn          KillFunc
}

type RelationalOption func(*relationalOptions)

func WithDefaultIsolation(l IsolationLevel) RelationalOption {
	return func(o *relationalOptions) {
		o.defaultIso = l
	}
}

func WithStreamThreshold(n int) RelationalOption {
	return func(o *relationalOptions) {
		if n > 0 {
			o.streamThreshold = n
		}
	}
}

func WithPrepStmtCap(n int) RelationalOption {
	return func(o *relationalOptions) {
		if n > 0 {
			o.prepStmtCap = n
		}
	}
}

// WithCancelHook: without it, cancellation aborts the caller but the source-side query keeps running.
func WithCancelHook(fn KillFunc) RelationalOption {
	return func(o *relationalOptions) {
		o.killFn = fn
	}
}

// NewRelationalAdapter returns nil if either argument is nil.
func NewRelationalAdapter(b *BaseAdapter, driver RelationalDriver, opts ...RelationalOption) *RelationalAdapter {
	if b == nil || driver == nil {
		return nil
	}
	cfg := relationalOptions{
		defaultIso:      IsoDefault,
		streamThreshold: defaultRowStreamThreshold,
		prepStmtCap:     defaultPrepStmtCap,
	}
	for _, o := range opts {
		o(&cfg)
	}
	r := &RelationalAdapter{
		BaseAdapter:     b,
		driver:          driver,
		prepStmts:       NewPrepStmtRegistry(cfg.prepStmtCap),
		defaultIso:      cfg.defaultIso,
		streamThreshold: cfg.streamThreshold,
	}
	if cfg.killFn != nil {
		r.cancel = NewCancelWatcher(b.observer, cfg.killFn)
	}
	return r
}

func (r *RelationalAdapter) Driver() RelationalDriver { return r.driver }

func (r *RelationalAdapter) PrepStmts() *PrepStmtRegistry { return r.prepStmts }

func (r *RelationalAdapter) DefaultIsolation() IsolationLevel { return r.defaultIso }

func (r *RelationalAdapter) StreamThreshold() int { return r.streamThreshold }

// WatchCancel: callers must defer stop() so the watchdog goroutine exits.
func (r *RelationalAdapter) WatchCancel(ctx context.Context, connID string) func() {
	if r.cancel == nil {
		return func() {}
	}
	return r.cancel.Watch(ctx, connID)
}
