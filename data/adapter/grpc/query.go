package grpc

import (
	"context"

	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *GrpcAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	gc, err := castConnection(conn)
	if err != nil {
		return core.Result{}, err
	}
	if gc.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "grpc_query_connection_closed")
	}
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if gateErr := a.runGate(ctx, policy.VerbRead, q.Target); gateErr != nil {
		return core.Result{}, gateErr
	}
	if err := gc.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer gc.admission.Release()
	op, err := gc.operations.Resolve(q.Target)
	if err != nil {
		return core.Result{}, err
	}
	if op.Spec.Kind != OperationQuery {
		return core.Result{}, core.New(core.INVALID_QUERY, "grpc_query_wrong_kind: "+q.Target)
	}
	req, err := a.Messages().Build(op.Input, parametersToMap(q.Parameters))
	if err != nil {
		return core.Result{}, err
	}
	ctx, cancel := withStatementTimeout(ctx, gc.cfg.StatementTimeout)
	defer cancel()
	md := a.outgoingMetadata(ctx, gc.cfg, "")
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
func parametersToMap(params map[string]core.FilterValue) map[string]any {
	if len(params) == 0 {
		return nil
	}
	out := make(map[string]any, len(params))
	for k, v := range params {
		raw, ok := core.UnwrapPlaintext(v)
		if !ok || raw == nil {
			continue
		}
		out[k] = raw
	}
	return out
}
