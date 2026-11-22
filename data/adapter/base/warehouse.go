package base

import (
	"context"
	"errors"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type JobHandle interface {
	ID() string
	Source() string
}

type JobState int

const (
	JobPending JobState = iota
	JobRunning
	JobSucceeded
	JobFailed
	JobCancelled
)

func (s JobState) String() string {
	switch s {
	case JobPending:
		return "pending"
	case JobRunning:
		return "running"
	case JobSucceeded:
		return "succeeded"
	case JobFailed:
		return "failed"
	case JobCancelled:
		return "cancelled"
	default:
		return fmt.Sprintf("unknown(%d)", int(s))
	}
}

// DryRunID is the dry-run job identifier for audit replay.
type Estimate struct {
	BytesScanned int64
	Credits      float64
	DryRunID     string
}

type Query struct {
	SQL        string
	Labels     map[string]string
	Parameters []core.Parameter
	Project    string
}

type Chunk struct {
	Rows []core.Row
	// Columns is nil when the source reports none.
	Columns    []string
	Bytes      int64
	NextCursor string
	Done       bool
}

// Implementations MUST NOT block beyond the submission RPC; long-running
// execution lives behind Poller.
type Submitter interface {
	Submit(ctx context.Context, q Query) (JobHandle, error)
}

type Poller interface {
	Poll(ctx context.Context, h JobHandle) (JobState, error)
}

type Estimator interface {
	Estimate(ctx context.Context, q Query) (Estimate, error)
}

// Canceller cancels an in-flight job. Implementations MUST be idempotent;
// cancelling a job that is already terminal is not an error.
type Canceller interface {
	Cancel(ctx context.Context, h JobHandle) error
}

type ChunkFetcher interface {
	Fetch(ctx context.Context, h JobHandle, cursor string) (Chunk, error)
}

type Hooks struct {
	Submitter    Submitter
	Poller       Poller
	Estimator    Estimator
	Canceller    Canceller
	ChunkFetcher ChunkFetcher
}

type WarehouseAdapter struct {
	*BaseAdapter
	hooks Hooks
}

func NewWarehouseAdapter(b *BaseAdapter, h Hooks) (*WarehouseAdapter, error) {
	var errs []error
	if b == nil {
		errs = append(errs, errors.New("nil BaseAdapter"))
	}
	if h.Submitter == nil {
		errs = append(errs, errors.New("missing Submitter hook"))
	}
	if h.Poller == nil {
		errs = append(errs, errors.New("missing Poller hook"))
	}
	if h.Estimator == nil {
		errs = append(errs, errors.New("missing Estimator hook"))
	}
	if h.Canceller == nil {
		errs = append(errs, errors.New("missing Canceller hook"))
	}
	if h.ChunkFetcher == nil {
		errs = append(errs, errors.New("missing ChunkFetcher hook"))
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return &WarehouseAdapter{BaseAdapter: b, hooks: h}, nil
}

func (w *WarehouseAdapter) Submit(ctx context.Context, q Query) (JobHandle, error) {
	return w.hooks.Submitter.Submit(ctx, q)
}

func (w *WarehouseAdapter) Poll(ctx context.Context, h JobHandle) (JobState, error) {
	return w.hooks.Poller.Poll(ctx, h)
}

func (w *WarehouseAdapter) Estimate(ctx context.Context, q Query) (Estimate, error) {
	return w.hooks.Estimator.Estimate(ctx, q)
}

func (w *WarehouseAdapter) Cancel(ctx context.Context, h JobHandle) error {
	return w.hooks.Canceller.Cancel(ctx, h)
}

func (w *WarehouseAdapter) Fetch(ctx context.Context, h JobHandle, cursor string) (Chunk, error) {
	return w.hooks.ChunkFetcher.Fetch(ctx, h, cursor)
}
