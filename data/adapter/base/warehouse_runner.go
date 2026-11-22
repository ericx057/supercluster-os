package base

import (
	"context"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// cleanupCancelTimeout bounds the best-effort Canceller call so a blocking implementation cannot stall the caller.
const cleanupCancelTimeout = 5 * time.Second

// CostCap: zero in a dimension means unbounded.
type CostCap struct {
	BytesMax   int64
	CreditsMax float64
}

type RunClock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realRunClock struct{}

func (realRunClock) Now() time.Time { return time.Now() }

func (realRunClock) Sleep(d time.Duration) { time.Sleep(d) }

type RunOptions struct {
	CostCap CostCap
	// InitialPollInterval defaults to 100 milliseconds when zero.
	InitialPollInterval time.Duration
	// MaxPollInterval defaults to 5 seconds when zero.
	MaxPollInterval time.Duration
	Clock           RunClock
}

// RunQuery cancels the job best-effort on ctx cancellation or poll error.
func (w *WarehouseAdapter) RunQuery(ctx context.Context, q Query, opts RunOptions) (JobHandle, error) {
	opts = applyRunOptionDefaults(opts)

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	est, err := w.hooks.Estimator.Estimate(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("estimate: %w", err)
	}
	if opts.CostCap.BytesMax > 0 && est.BytesScanned > opts.CostCap.BytesMax {
		return nil, core.New(
			core.QUERY_TOO_EXPENSIVE,
			fmt.Sprintf("estimated %d bytes exceeds cap %d", est.BytesScanned, opts.CostCap.BytesMax),
		)
	}
	if opts.CostCap.CreditsMax > 0 && est.Credits > opts.CostCap.CreditsMax {
		return nil, core.New(
			core.QUERY_TOO_EXPENSIVE,
			fmt.Sprintf("estimated %.2f credits exceeds cap %.2f", est.Credits, opts.CostCap.CreditsMax),
		)
	}

	h, err := w.hooks.Submitter.Submit(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("submit: %w", err)
	}

	interval := opts.InitialPollInterval
	for {
		if cerr := ctx.Err(); cerr != nil {
			w.cancelBestEffort(h)
			return h, cerr
		}
		state, perr := w.hooks.Poller.Poll(ctx, h)
		if perr != nil {
			w.cancelBestEffort(h)
			return h, fmt.Errorf("poll: %w", perr)
		}
		switch state {
		case JobSucceeded:
			return h, nil
		case JobFailed:
			return h, core.New(
				core.INTERNAL_ERROR,
				fmt.Sprintf("job %s failed", h.ID()),
			)
		case JobCancelled:
			return h, core.New(
				core.CONTEXT_CANCELED,
				fmt.Sprintf("job %s cancelled", h.ID()),
			)
		}
		opts.Clock.Sleep(interval)
		interval = nextInterval(interval, opts.MaxPollInterval)
	}
}

func (w *WarehouseAdapter) cancelBestEffort(h JobHandle) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupCancelTimeout)
	defer cancel()
	_ = w.hooks.Canceller.Cancel(ctx, h)
}

const (
	defaultInitialPollInterval = 100 * time.Millisecond
	defaultMaxPollInterval     = 5 * time.Second
)

func applyRunOptionDefaults(opts RunOptions) RunOptions {
	if opts.InitialPollInterval <= 0 {
		opts.InitialPollInterval = defaultInitialPollInterval
	}
	if opts.MaxPollInterval <= 0 {
		opts.MaxPollInterval = defaultMaxPollInterval
	}
	if opts.Clock == nil {
		opts.Clock = realRunClock{}
	}
	return opts
}

// Guards against int64 overflow when max is set near math.MaxInt64.
func nextInterval(current, max time.Duration) time.Duration {
	if current >= max {
		return max
	}
	if current > max/2 {
		return max
	}
	return current * 2
}
