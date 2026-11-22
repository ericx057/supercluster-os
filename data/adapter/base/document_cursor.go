package base

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func errorsAs(err error, target any) bool { return errors.As(err, target) }

const defaultDocStreamBuffer = 16

// Next must not be called concurrently.
type DocumentCursor interface {
	Next(ctx context.Context) bool
	// Doc must return a fresh map per row: the map is sent on a channel and not copied.
	Doc() map[string]any
	Err() error
	// Close must be idempotent.
	Close() error
}

type DocStreamOptions struct {
	ChannelBuffer int
}

// StreamFromDocCursor: errCh receives one terminal value (nil on clean EOS) then closes.
// Cancelling ctx yields QUERY_TIMEOUT.
func StreamFromDocCursor(ctx context.Context, cursor DocumentCursor, opts DocStreamOptions) (<-chan map[string]any, <-chan error) {
	buf := opts.ChannelBuffer
	if buf <= 0 {
		buf = defaultDocStreamBuffer
	}
	out := make(chan map[string]any, buf)
	errCh := make(chan error, 1)
	if cursor == nil {
		close(out)
		errCh <- core.New(core.INTERNAL_ERROR, "stream_nil_doc_cursor")
		close(errCh)
		return out, errCh
	}

	go func() {
		defer close(out)
		defer close(errCh)
		defer cursor.Close()

		for cursor.Next(ctx) {
			doc := cursor.Doc()
			select {
			case out <- doc:
			case <-ctx.Done():
				errCh <- core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
				return
			}
		}
		// ctx wins so callers can tell a timeout from a driver error.
		if err := ctx.Err(); err != nil {
			errCh <- core.Wrap(core.QUERY_TIMEOUT, err)
			return
		}
		if err := cursor.Err(); err != nil {
			// Keep an existing *core.Error classification instead of masking it as INTERNAL_ERROR.
			var ce *core.Error
			if errorsAs(err, &ce) {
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
