package mongodb

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type killOpDatabase interface {
	RunCommand(ctx context.Context, cmd map[string]any) ([]byte, error)
}

func NewMongoKillFunc(db killOpDatabase) base.KillFunc {
	if db == nil {
		return func(_ context.Context, _ string) {}
	}
	return func(ctx context.Context, connID string) {
		_, _ = db.RunCommand(ctx, map[string]any{"killOp": connID})
	}
}
