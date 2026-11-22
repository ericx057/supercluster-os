package snowflake

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const profileEstimateID = "snowflake-profile"

type costEstimator struct {
	driver Driver
	config Config
}

func newCostEstimator(d Driver, cfg Config) (*costEstimator, error) {
	if d == nil {
		return nil, errors.New("snowflake: nil driver")
	}
	return &costEstimator{driver: d, config: cfg}, nil
}

func (c *costEstimator) Estimate(ctx context.Context, q base.Query) (base.Estimate, error) {
	if q.SQL == "" {
		return base.Estimate{}, core.New(core.INVALID_QUERY, "snowflake: empty SQL")
	}
	req := SubmitRequest{
		SQL:        q.SQL,
		Parameters: append([]core.Parameter(nil), q.Parameters...),
		Warehouse:  c.config.Warehouse,
		Role:       c.config.Role,
		Database:   c.config.Database,
		Schema:     c.config.Schema,
	}
	if deadline, ok := ctx.Deadline(); ok {
		req.Deadline = deadline
	}
	est, err := c.driver.EstimateCredits(ctx, req)
	if err != nil {
		return base.Estimate{}, translateOrWrap("estimate", err)
	}
	return base.Estimate{
		BytesScanned: 0,
		Credits:      est.CreditsApprox,
		DryRunID:     profileEstimateID,
	}, nil
}

var _ base.Estimator = (*costEstimator)(nil)
