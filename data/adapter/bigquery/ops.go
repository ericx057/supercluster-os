package bigquery

import (
	"context"
	"errors"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type ops struct {
	driver Driver
	config Config
}

func newOps(d Driver, cfg Config) (*ops, error) {
	if d == nil {
		return nil, errors.New("bigquery: nil driver")
	}
	return &ops{driver: d, config: cfg}, nil
}

func (o *ops) Submit(ctx context.Context, q base.Query) (base.JobHandle, error) {
	req := buildSubmitRequest(ctx, o.config, q)
	h, err := o.driver.SubmitJob(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("bigquery: submit: %w", err)
	}
	return h, nil
}

func (o *ops) Poll(ctx context.Context, h base.JobHandle) (base.JobState, error) {
	bh, err := assertJobHandle(h)
	if err != nil {
		return base.JobPending, err
	}
	state, err := o.driver.PollJob(ctx, bh)
	if err != nil {
		return base.JobPending, fmt.Errorf("bigquery: poll: %w", err)
	}
	return state, nil
}

// A fresh background context so the cancel still sends after the caller ctx is done.
func (o *ops) Cancel(_ context.Context, h base.JobHandle) error {
	bh, err := assertJobHandle(h)
	if err != nil {
		return err
	}
	if err := o.driver.CancelJob(context.Background(), bh); err != nil {
		return fmt.Errorf("bigquery: cancel: %w", err)
	}
	return nil
}

func (o *ops) Submitter() base.Submitter { return o }
func (o *ops) Poller() base.Poller       { return o }
func (o *ops) Canceller() base.Canceller { return o }
