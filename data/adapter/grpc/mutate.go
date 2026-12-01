package grpc

import (
	"context"

	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *GrpcAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	verb := policy.VerbWrite
	if m.Verb == core.MutationVerbDelete {
		verb = policy.VerbDelete
	}
	if gateErr := a.runGate(ctx, verb, m.Target); gateErr != nil {
		return core.Result{}, gateErr
	}
	gc, err := castConnection(conn)
	if err != nil {
		return core.Result{}, err
	}
	if gc.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "grpc_mutate_connection_closed")
	}
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if err := gc.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer gc.admission.Release()
	op, err := gc.operations.Resolve(m.Target)
	if err != nil {
		return core.Result{}, err
	}
	if op.Spec.Kind != OperationMutation {
		return core.Result{}, core.New(core.INVALID_QUERY, "grpc_mutate_wrong_kind: "+m.Target)
	}
	req, err := a.Messages().Build(op.Input, recordToMap(m.Record))
	if err != nil {
		return core.Result{}, err
	}
	ctx, cancel := withStatementTimeout(ctx, gc.cfg.StatementTimeout)
	defer cancel()
	md := a.outgoingMetadata(ctx, gc.cfg, "")
	if op.Spec.IdempotencyMetadataKey != "" && m.IdempotencyKey != "" {
		md.Set(op.Spec.IdempotencyMetadataKey, m.IdempotencyKey)
	}
	resp := dynamicpb.NewMessage(op.Output)
	if err := gc.driver.UnaryInvoke(ctx, op.Spec.Method, req, resp, md); err != nil {
		return core.Result{}, MapStatus(err)
	}
	return core.Result{
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		RowCount:       1,
	}, nil
}

// Nulls are dropped so proto fields keep their zero value instead of a type mismatch.
func recordToMap(record map[string]core.FilterValue) map[string]any {
	if len(record) == 0 {
		return nil
	}
	out := make(map[string]any, len(record))
	for k, v := range record {
		raw, ok := core.UnwrapPlaintext(v)
		if !ok || raw == nil {
			continue
		}
		out[k] = raw
	}
	return out
}
