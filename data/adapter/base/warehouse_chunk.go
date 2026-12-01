package base

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var ErrClosed = errors.New("chunk result closed")

// ChunkResult: MaxRows <= 0 is unbounded; past the cap Next returns io.EOF and Stats reports truncated.
// One mutex spans Fetch, so a ChunkFetcher must not call back into ChunkResult (deadlock).
type ChunkResult struct {
	handle  JobHandle
	fetcher ChunkFetcher
	maxRows int64

	mu        sync.Mutex
	buf       []core.Row
	columns   []string
	cursor    string
	done      bool
	truncated bool
	rowCount  int64
	bytes     int64
	closed    bool
	err       error
}

// NewChunkResult returns nil when fetcher is nil.
func NewChunkResult(h JobHandle, f ChunkFetcher, maxRows int64) *ChunkResult {
	if f == nil {
		return nil
	}
	return &ChunkResult{
		handle:  h,
		fetcher: f,
		maxRows: maxRows,
	}
}

// Next: fetcher errors are sticky and close the stream.
func (c *ChunkResult) Next(ctx context.Context) (core.Row, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return core.Row{}, c.err
	}
	if c.closed {
		return core.Row{}, ErrClosed
	}

	if c.maxRows > 0 && c.rowCount >= c.maxRows {
		c.truncated = true
		c.buf = nil
		return core.Row{}, io.EOF
	}

	for len(c.buf) == 0 && !c.done {
		prevCursor := c.cursor
		chunk, err := c.fetcher.Fetch(ctx, c.handle, c.cursor)
		if err != nil {
			c.err = fmt.Errorf("chunk fetch: %w", err)
			c.closed = true
			return core.Row{}, c.err
		}
		c.buf = append(c.buf, chunk.Rows...)
		c.bytes += chunk.Bytes
		c.cursor = chunk.NextCursor
		c.done = chunk.Done
		if len(chunk.Columns) > 0 {
			c.columns = chunk.Columns
		}
		if len(chunk.Rows) == 0 && (chunk.NextCursor == "" || chunk.NextCursor == prevCursor) {
			break
		}
	}

	if len(c.buf) == 0 {
		return core.Row{}, io.EOF
	}

	if c.maxRows > 0 && c.rowCount >= c.maxRows {
		c.truncated = true
		c.buf = nil
		return core.Row{}, io.EOF
	}

	r := c.buf[0]
	c.buf = c.buf[1:]
	c.rowCount++
	return r, nil
}

// Stats: bytes is not reduced on truncation.
func (c *ChunkResult) Stats() (rowCount, bytes int64, truncated bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rowCount, c.bytes, c.truncated
}

// Columns is nil until the first Fetch, which sets it even for a zero-row result.
func (c *ChunkResult) Columns() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.columns
}

// Close releases the stream and is idempotent; after Close, Next returns ErrClosed.
func (c *ChunkResult) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	c.buf = nil
	return nil
}
