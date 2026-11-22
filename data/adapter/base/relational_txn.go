package base

import (
	"context"
	"errors"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type IsolationLevel int

const (
	IsoDefault IsolationLevel = iota
	IsoReadUncommitted
	IsoReadCommitted
	IsoRepeatableRead
	IsoSerializable
)

func (l IsolationLevel) String() string {
	switch l {
	case IsoDefault:
		return "default"
	case IsoReadUncommitted:
		return "read_uncommitted"
	case IsoReadCommitted:
		return "read_committed"
	case IsoRepeatableRead:
		return "repeatable_read"
	case IsoSerializable:
		return "serializable"
	default:
		return "unspecified"
	}
}

type TxnOptions struct {
	Isolation IsolationLevel
	ReadOnly  bool
}

// A nil RelationalTx with a nil error is a driver bug, treated as INTERNAL_ERROR.
type RelationalDriver interface {
	// BeginTx must honour opts.Isolation and opts.ReadOnly.
	BeginTx(ctx context.Context, conn core.Connection, opts TxnOptions) (RelationalTx, error)
}

type RelationalTx interface {
	// Commit invalidates the handle; later Commit/Rollback calls are no-ops.
	Commit(ctx context.Context) error
	// Rollback is idempotent: callers may roll back after a failed Commit.
	Rollback(ctx context.Context) error
}

// TxnFunc: nil commits, an error rolls back, a panic rolls back with INTERNAL_ERROR.
type TxnFunc func(ctx context.Context, tx RelationalTx) error

func (r *RelationalAdapter) RunTxn(ctx context.Context, conn core.Connection, opts TxnOptions, fn TxnFunc) error {
	if r == nil {
		return core.New(core.INTERNAL_ERROR, "relational_nil_receiver")
	}
	if fn == nil {
		return core.New(core.INVALID_QUERY, "nil_txn_fn")
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	resolvedOpts := opts
	if resolvedOpts.Isolation == IsoDefault {
		resolvedOpts.Isolation = r.defaultIso
	}

	tx, err := r.driver.BeginTx(ctx, conn, resolvedOpts)
	if err != nil {
		return r.errs.WrapTranslate(err)
	}
	if tx == nil {
		return core.New(core.INTERNAL_ERROR, "driver_returned_nil_tx")
	}

	var fnErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				fnErr = core.Wrap(core.INTERNAL_ERROR, fmt.Errorf("panic: %v", r))
			}
		}()
		fnErr = fn(ctx, tx)
	}()

	if fnErr != nil {
		// Rollback errors do not override the fn error.
		_ = tx.Rollback(context.Background())
		var ce *core.Error
		if errors.As(fnErr, &ce) {
			return ce
		}
		return core.Wrap(core.INTERNAL_ERROR, fnErr)
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(context.Background())
		return r.errs.WrapTranslate(err)
	}
	return nil
}
