package graphql

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *GraphqlAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	verb := policy.VerbWrite
	if m.Verb == core.MutationVerbDelete {
		verb = policy.VerbDelete
	}
	if gateErr := a.runGate(ctx, verb, m.Target); gateErr != nil {
		return core.Result{}, gateErr
	}
	c, ok := conn.(*graphqlConnection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_conn_invalid_type")
	}
	if c.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_conn_closed")
	}
	if !knownMutationVerb(m.Verb) {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_mutate_verb_unsupported")
	}
	op, opErr := c.registry.Resolve(m.Target)
	if opErr != nil {
		return core.Result{}, opErr
	}
	if op.Kind != OperationMutation {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_operation_kind_mismatch")
	}
	body, bErr := BuildBody(op, m.Record)
	if bErr != nil {
		return core.Result{}, bErr
	}
	res, err := a.dispatchWithHeaders(ctx, c, body, m.IdempotencyKey)
	if err != nil {
		return core.Result{}, err
	}
	res.RowCount = 1
	return res, nil
}

func knownMutationVerb(v core.MutationVerb) bool {
	switch v {
	case core.MutationVerbInsert, core.MutationVerbUpdate, core.MutationVerbUpsert, core.MutationVerbDelete:
		return true
	}
	return false
}
