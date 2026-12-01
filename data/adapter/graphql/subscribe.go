package graphql

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *GraphqlAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	if gateErr := a.runGate(ctx, policy.VerbRead, sub.Target); gateErr != nil {
		return nil, gateErr
	}
	c, ok := conn.(*graphqlConnection)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "graphql_conn_invalid_type")
	}
	if c.closed.Load() {
		return nil, core.New(core.INVALID_QUERY, "graphql_conn_closed")
	}
	if a.bus == nil {
		return nil, core.New(core.FEATURE_DISABLED, "graphql_subscribe_no_bus")
	}
	if !c.cfg.EnableSubscriptions {
		return nil, core.New(core.FEATURE_DISABLED, "graphql_subscribe_disabled_by_source")
	}
	op, opErr := c.registry.Resolve(sub.Target)
	if opErr != nil {
		return nil, opErr
	}
	if op.Kind != OperationSubscription {
		return nil, core.New(core.INVALID_QUERY, "graphql_operation_kind_mismatch")
	}
	topic := Topic{
		Tenant:    c.tenant,
		Source:    c.source,
		Operation: op.Name,
		Filter:    sub.Filter,
		Cursor:    sub.Cursor,
	}
	watch, err := a.bus.Subscribe(ctx, topic)
	if err != nil {
		return nil, core.Wrap(core.SOURCE_UNAVAILABLE, err)
	}
	return watch, nil
}
