package base

import (
	"context"
	"errors"
	"io"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Columns are captured on the first row and never change after.
type ChunkStream struct {
	cr        *ChunkResult
	translate func(error) error
	cols      []string
	row       []any
	err       error
	done      bool
}

var _ core.RowReader = (*ChunkStream)(nil)

// NewChunkStream wraps cr; translate (optional) maps fetch errors to core errors.
func NewChunkStream(cr *ChunkResult, translate func(error) error) *ChunkStream {
	return &ChunkStream{cr: cr, translate: translate, done: cr == nil}
}

func (s *ChunkStream) Next(ctx context.Context) bool {
	if s.done {
		return false
	}
	r, err := s.cr.Next(ctx)
	if err != nil {
		s.done, s.row = true, nil
		if !errors.Is(err, io.EOF) {
			s.err = err
			if s.translate != nil {
				s.err = s.translate(err)
			}
		}
		return false
	}
	if s.cols == nil {
		s.cols = s.cr.Columns()
	}
	// A value without its own column name cannot be governed by name downstream.
	if len(r.Values) != len(s.cols) {
		s.done, s.row = true, nil
		s.err = core.New(core.INTERNAL_ERROR, "warehouse_row_column_mismatch")
		return false
	}
	s.row = r.Values
	return true
}

func (s *ChunkStream) Err() error { return s.err }

func (s *ChunkStream) Close() error {
	s.done = true
	if s.cr == nil {
		return nil
	}
	return s.cr.Close()
}

// Columns returns the column names; valid after the first Next() == true.
func (s *ChunkStream) Columns() []string { return s.cols }

// Row returns the current row; not valid past the next Next().
func (s *ChunkStream) Row() []any { return s.row }
