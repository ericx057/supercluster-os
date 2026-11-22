package bigquery

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type streamingInserter struct {
	driver  Driver
	enabled bool
}

func newStreamingInserter(d Driver, enabled bool) (*streamingInserter, error) {
	if d == nil {
		return nil, errors.New("bigquery: nil driver")
	}
	return &streamingInserter{driver: d, enabled: enabled}, nil
}

func (s *streamingInserter) Insert(ctx context.Context, table TableRef, rows []Row) error {
	if !s.enabled {
		return core.New(core.FEATURE_DISABLED, "bigquery: streaming inserts disabled")
	}
	if len(rows) == 0 {
		return nil
	}
	if table.Project == "" {
		return core.New(core.INVALID_QUERY, "bigquery: streaming insert: project required")
	}
	if table.Dataset == "" {
		return core.New(core.INVALID_QUERY, "bigquery: streaming insert: dataset required")
	}
	if table.Table == "" {
		return core.New(core.INVALID_QUERY, "bigquery: streaming insert: table required")
	}
	if err := s.driver.StreamingInsert(ctx, table, rows); err != nil {
		return Translate(err)
	}
	return nil
}
