package postgres

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func NewKillFunc(drv Driver, lookup func(connID string) (uint32, bool)) base.KillFunc {
	return func(ctx context.Context, connID string) {
		pid, ok := lookup(connID)
		if !ok {
			return
		}
		// Best-effort: the server-side statement_timeout is the backstop.
		_ = drv.Cancel(ctx, pid)
	}
}
