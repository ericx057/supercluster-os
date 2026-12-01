package base

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const defaultStreamBuffer = 16

// Next must not be called concurrently.
type RelationalCursor interface {
	Next(ctx context.Context) bool
	// Row's slice is valid only until the next Next call.
	Row() []any
	Err() error
	// Close must be idempotent.
	Close() error
}

type StreamOptions struct {
	ChannelBuffer int
}

// StreamFromCursor: errCh receives one terminal value (nil on clean EOS) then closes.
// Cancelling ctx yields QUERY_TIMEOUT.
func StreamFromCursor(ctx context.Context, cursor RelationalCursor, opts StreamOptions) (<-chan []any, <-chan error) {
	buf := opts.ChannelBuffer
	if buf <= 0 {
		buf = defaultStreamBuffer
	}
	out := make(chan []any, buf)
	errCh := make(chan error, 1)
	if cursor == nil {
		close(out)
		errCh <- core.New(core.INTERNAL_ERROR, "stream_nil_cursor")
		close(errCh)
		return out, errCh
	}

	go func() {
		defer close(out)
		defer close(errCh)
		defer cursor.Close()

		for cursor.Next(ctx) {
			src := cursor.Row()
			row := make([]any, len(src))
			copy(row, src)
			select {
			case out <- row:
			case <-ctx.Done():
				errCh <- core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
				return
			}
		}
		if err := ctx.Err(); err != nil {
			errCh <- core.Wrap(core.QUERY_TIMEOUT, err)
			return
		}
		if err := cursor.Err(); err != nil {
			var ce *core.Error
			if errors.As(err, &ce) {
				errCh <- ce
			} else {
				errCh <- core.Wrap(core.INTERNAL_ERROR, err)
			}
			return
		}
		errCh <- nil
	}()
	return out, errCh
}
