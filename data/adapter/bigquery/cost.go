package bigquery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// BigQuery dry-runs have no job ID; this label marks a record as estimated rather than executed.
const dryRunIDLabel = "dry-run"

type costEstimator struct {
	driver Driver
	config Config
}

func newCostEstimator(d Driver, cfg Config) (*costEstimator, error) {
	if d == nil {
		return nil, errors.New("bigquery: nil driver")
	}
	return &costEstimator{driver: d, config: cfg}, nil
}

// Estimate issues a dry-run; cache-hit results project to zero BytesScanned.
func (c *costEstimator) Estimate(ctx context.Context, q base.Query) (base.Estimate, error) {
	if q.SQL == "" {
		return base.Estimate{}, core.New(core.INVALID_QUERY, "bigquery: empty SQL")
	}
	req := buildSubmitRequest(ctx, c.config, q)
	result, err := c.driver.DryRun(ctx, req)
	if err != nil {
		return base.Estimate{}, fmt.Errorf("bigquery: dry-run: %w", err)
	}
	var bytesScanned int64
	if !result.CacheHit {
		bytesScanned = result.BytesProcessed
	}
	return base.Estimate{
		BytesScanned: bytesScanned,
		Credits:      0,
		DryRunID:     dryRunIDLabel,
	}, nil
}

func buildSubmitRequest(ctx context.Context, cfg Config, q base.Query) SubmitRequest {
	project := q.Project
	if project == "" {
		project = cfg.Project
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(cfg.DefaultQueryTimeout)
	}
	return SubmitRequest{
		SQL:        q.SQL,
		Project:    project,
		Dataset:    cfg.Dataset,
		Labels:     q.Labels,
		Parameters: q.Parameters,
		Deadline:   deadline,
	}
}

var _ base.Estimator = (*costEstimator)(nil)
