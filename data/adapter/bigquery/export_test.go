package bigquery

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type OpsForTest struct{ inner *ops }

func (o OpsForTest) Submitter() base.Submitter { return o.inner.Submitter() }

func (o OpsForTest) Poller() base.Poller { return o.inner.Poller() }

func (o OpsForTest) Canceller() base.Canceller { return o.inner.Canceller() }

func NewOpsForTest(d Driver, cfg Config) (OpsForTest, error) {
	inner, err := newOps(d, cfg)
	if err != nil {
		return OpsForTest{}, err
	}
	return OpsForTest{inner: inner}, nil
}

func NewCostEstimatorForTest(d Driver, cfg Config) (base.Estimator, error) {
	inner, err := newCostEstimator(d, cfg)
	if err != nil {
		return nil, err
	}
	return inner, nil
}

type StreamingInserterForTest struct{ inner *streamingInserter }

func (s *StreamingInserterForTest) Insert(ctx context.Context, table TableRef, rows []Row) error {
	return s.inner.Insert(ctx, table, rows)
}

func NewStreamingInserterForTest(d Driver, enabled bool) (*StreamingInserterForTest, error) {
	inner, err := newStreamingInserter(d, enabled)
	if err != nil {
		return nil, err
	}
	return &StreamingInserterForTest{inner: inner}, nil
}
