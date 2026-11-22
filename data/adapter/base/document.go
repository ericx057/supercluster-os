package base

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type DocumentAdapter struct {
	*BaseAdapter

	driver          DocumentDriver
	cancel          *CancelWatcher
	streamThreshold int
	sampleSize      int
	aggWhitelist    *AggregationWhitelist
}

const defaultDocSampleSize = 100

type DocumentDriver interface {
	Dial(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error)
}

type documentOptions struct {
	streamThreshold int
	sampleSize      int
	killFn          KillFunc
	aggWhitelist    *AggregationWhitelist
}

type DocumentOption func(*documentOptions)

// WithDocStreamThreshold: non-positive values fall back to the default, so streaming is never disabled.
func WithDocStreamThreshold(n int) DocumentOption {
	return func(o *documentOptions) {
		if n > 0 {
			o.streamThreshold = n
		}
	}
}

// WithDocCancelHook: without it, cancellation aborts the caller but the source-side query keeps running.
func WithDocCancelHook(fn KillFunc) DocumentOption {
	return func(o *documentOptions) {
		o.killFn = fn
	}
}

func WithDocSampleSize(n int) DocumentOption {
	return func(o *documentOptions) {
		if n > 0 {
			o.sampleSize = n
		}
	}
}

// WithDocAggregationWhitelist: nil means DefaultAggregationWhitelist, so the gate cannot be disabled.
func WithDocAggregationWhitelist(w *AggregationWhitelist) DocumentOption {
	return func(o *documentOptions) {
		if w != nil {
			o.aggWhitelist = w
		}
	}
}

// NewDocumentAdapter returns nil if either argument is nil.
func NewDocumentAdapter(b *BaseAdapter, driver DocumentDriver, opts ...DocumentOption) *DocumentAdapter {
	if b == nil || driver == nil {
		return nil
	}
	cfg := documentOptions{
		streamThreshold: defaultRowStreamThreshold,
		sampleSize:      defaultDocSampleSize,
		aggWhitelist:    DefaultAggregationWhitelist(),
	}
	for _, o := range opts {
		o(&cfg)
	}
	d := &DocumentAdapter{
		BaseAdapter:     b,
		driver:          driver,
		streamThreshold: cfg.streamThreshold,
		sampleSize:      cfg.sampleSize,
		aggWhitelist:    cfg.aggWhitelist,
	}
	if cfg.killFn != nil {
		d.cancel = NewCancelWatcher(b.observer, cfg.killFn)
	}
	return d
}

func (d *DocumentAdapter) Driver() DocumentDriver { return d.driver }

func (d *DocumentAdapter) StreamThreshold() int { return d.streamThreshold }

func (d *DocumentAdapter) SampleSize() int { return d.sampleSize }

// WatchCancel: callers must defer stop() so the watchdog goroutine exits.
func (d *DocumentAdapter) WatchCancel(ctx context.Context, connID string) func() {
	if d.cancel == nil {
		return func() {}
	}
	return d.cancel.Watch(ctx, connID)
}

// AggregationWhitelist must be consulted before any driver call so a disallowed stage never reaches the source.
func (d *DocumentAdapter) AggregationWhitelist() *AggregationWhitelist {
	return d.aggWhitelist
}
