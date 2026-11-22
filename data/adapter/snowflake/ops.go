package snowflake

import (
	"context"
	"errors"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type warehouseResumeProbe interface {
	NotifyResume(ctx context.Context, source string, warehouseName string)
}

type ops struct {
	driver Driver
	config Config
	probe  warehouseResumeProbe
	source string
}

func newOps(d Driver, cfg Config, probe warehouseResumeProbe, source string) (*ops, error) {
	if d == nil {
		return nil, errors.New("snowflake: nil driver")
	}
	if probe == nil {
		return nil, errors.New("snowflake: nil warehouseResumeProbe")
	}
	return &ops{driver: d, config: cfg, probe: probe, source: source}, nil
}

func (o *ops) Submit(ctx context.Context, q base.Query) (base.JobHandle, error) {
	req := o.buildSubmitRequest(ctx, q)
	resp, err := o.driver.SubmitJob(ctx, req)
	if err != nil {
		return nil, translateOrWrap("submit", err)
	}
	if resp.WarehouseResumed {
		o.probe.NotifyResume(ctx, o.source, resp.WarehouseName)
	}
	return resp.Handle, nil
}

func (o *ops) Poll(ctx context.Context, h base.JobHandle) (base.JobState, error) {
	jh, err := assertJobHandle(h)
	if err != nil {
		return base.JobFailed, core.New(core.INTERNAL_ERROR, "snowflake: foreign JobHandle on Poll")
	}
	state, err := o.driver.PollJob(ctx, jh)
	if err != nil {
		return base.JobFailed, translateOrWrap("poll", err)
	}
	return state, nil
}

// Cancelling a terminal job is not an error.
func (o *ops) Cancel(ctx context.Context, h base.JobHandle) error {
	jh, err := assertJobHandle(h)
	if err != nil {
		return core.New(core.INTERNAL_ERROR, "snowflake: foreign JobHandle on Cancel")
	}
	if err := o.driver.CancelJob(ctx, jh); err != nil {
		return translateOrWrap("cancel", err)
	}
	return nil
}

func (o *ops) buildSubmitRequest(ctx context.Context, q base.Query) SubmitRequest {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(o.config.DefaultQueryTimeout)
	}
	params := append([]core.Parameter(nil), q.Parameters...)
	return SubmitRequest{
		SQL:        q.SQL,
		Parameters: params,
		Warehouse:  o.config.Warehouse,
		Role:       o.config.Role,
		Database:   o.config.Database,
		Schema:     o.config.Schema,
		Deadline:   deadline,
	}
}

func translateOrWrap(stage string, err error) error {
	if err == nil {
		return nil
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}
	if translated := Translate(err); translated != nil {
		return translated
	}
	return core.New(core.INTERNAL_ERROR, "snowflake: "+stage)
}

var (
	_ base.Submitter = (*ops)(nil)
	_ base.Poller    = (*ops)(nil)
	_ base.Canceller = (*ops)(nil)
)
