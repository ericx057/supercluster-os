package mysql

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func NewMyKillFunc(poolGet func() Pool, lookup func(checkoutID string) (uint64, bool)) base.KillFunc {
	return func(ctx context.Context, checkoutID string) {
		pool := poolGet()
		if pool == nil {
			return
		}
		serverID, ok := lookup(checkoutID)
		if !ok {
			return
		}
		side, err := pool.Acquire(ctx)
		if err != nil {
			return
		}
		defer func() { _ = side.Close() }()
		_, _ = side.ExecContext(ctx, "KILL QUERY ?", serverID)
	}
}
