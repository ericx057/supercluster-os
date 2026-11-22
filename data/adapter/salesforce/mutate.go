package salesforce

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func (a *SalesforceAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	return core.Result{}, core.New(core.FEATURE_DISABLED, "salesforce_mutate_unsupported")
}
