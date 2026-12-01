package dynamodb

import (
	"context"
	"errors"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *DynamoDBAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	verb := policy.VerbWrite
	if m.Verb == core.MutationVerbDelete {
		verb = policy.VerbDelete
	}
	if _, gateErr := a.runGate(ctx, verb, m.Target, nil, policy.FilterKeys(m.Conditions.Root)); gateErr != nil {
		return core.Result{}, gateErr
	}
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_foreign_connection")
	}
	if dc.closed.Load() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "dynamodb_mutate_connection_closed")
	}
	if m.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_target_empty")
	}
	if !tableAllowed(a.cfg.Tables, m.Target) {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_unknown_table")
	}
	ks, ok := a.cfg.KeySchemas[m.Target]
	if !ok || ks.PKName == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_key_schema_missing")
	}

	// Admission runs before WrapMutate so a cancelled ctx reports QUERY_TIMEOUT, not RATE_LIMITED.
	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	return a.WrapMutate(ctx, m, func(ctx context.Context) (core.Result, error) {
		switch m.Verb {
		case core.MutationVerbInsert:
			return a.runInsert(ctx, dc, m, ks)
		case core.MutationVerbUpdate:
			return a.runUpdate(ctx, dc, m, ks)
		case core.MutationVerbDelete:
			return a.runDelete(ctx, dc, m, ks)
		}
		// Upsert is deliberately unsupported.
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_unknown_verb")
	})
}

// attribute_not_exists on the partition key rejects a reused idempotency key.
func (a *DynamoDBAdapter) runInsert(ctx context.Context, dc *dynamoConnection, m core.Mutation, ks KeySchema) (core.Result, error) {
	if len(m.Record) == 0 {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_insert_empty_record")
	}
	if _, ok := m.Record[ks.PKName]; !ok {
		// PutItem would store an item without the key, so reject it first.
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_insert_missing_pk")
	}

	item, err := recordToItem(m.Record)
	if err != nil {
		return core.Result{}, err
	}

	b := NewExprBuilder()
	guard := "attribute_not_exists(" + b.AddName(ks.PKName) + ")"

	in := PutItemInput{
		TableName:                m.Target,
		Item:                     item,
		ConditionExpression:      guard,
		ExpressionAttributeNames: b.Names(),
	}
	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.PutItem(armedCtx, in)
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		wrapped := a.errs.Wrap(err)
		if isConditionalCheckFailed(err) {
			// Wrap drops field values; only the key name reaches FieldKeys.
			cerr := core.Wrap(core.INVALID_QUERY, err,
				core.Field{Key: "idempotency_key", Value: m.IdempotencyKey},
			)
			cerr.Message = "dynamodb_mutate_idempotency_key_reused"
			return core.Result{}, cerr
		}
		return core.Result{}, wrapped
	}
	a.poison.Reset()
	a.capacity.Report(ctx, out.ConsumedCapacity)
	return a.buildMutateResult(m, 1), nil
}

func (a *DynamoDBAdapter) runUpdate(ctx context.Context, dc *dynamoConnection, m core.Mutation, ks KeySchema) (core.Result, error) {
	key, err := BuildKey(m.Conditions, ks.PKName, ks.SKName)
	if err != nil {
		return core.Result{}, rewriteWhereNotKey(err)
	}

	expr, names, values, err := BuildUpdate(m.Record)
	if err != nil {
		return core.Result{}, err
	}

	in := UpdateItemInput{
		TableName:                 m.Target,
		Key:                       key,
		UpdateExpression:          expr,
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	}
	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.UpdateItem(armedCtx, in)
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		if isConditionalCheckFailed(err) {
			cerr := core.Wrap(core.INVALID_QUERY, err)
			cerr.Message = "dynamodb_mutate_update_conflict"
			return core.Result{}, cerr
		}
		return core.Result{}, a.errs.Wrap(err)
	}
	a.poison.Reset()
	a.capacity.Report(ctx, out.ConsumedCapacity)
	return a.buildMutateResult(m, 1), nil
}

func (a *DynamoDBAdapter) runDelete(ctx context.Context, dc *dynamoConnection, m core.Mutation, ks KeySchema) (core.Result, error) {
	if len(m.Record) != 0 {
		return core.Result{}, core.New(core.INVALID_QUERY, "dynamodb_mutate_delete_record_must_be_empty")
	}
	key, err := BuildKey(m.Conditions, ks.PKName, ks.SKName)
	if err != nil {
		return core.Result{}, rewriteWhereNotKey(err)
	}
	in := DeleteItemInput{TableName: m.Target, Key: key}
	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.DeleteItem(armedCtx, in)
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		return core.Result{}, a.errs.Wrap(err)
	}
	a.poison.Reset()
	a.capacity.Report(ctx, out.ConsumedCapacity)
	return a.buildMutateResult(m, 1), nil
}

// NULL is stored as NULL here, unlike BuildUpdate where it means REMOVE.
func recordToItem(record map[string]core.FilterValue) (Item, error) {
	out := make(Item, len(record))
	for k, v := range record {
		attr, err := FilterValueToAttr(v)
		if err != nil {
			return nil, err
		}
		out[k] = attr
	}
	return out, nil
}

func rewriteWhereNotKey(err error) error {
	if cerr, ok := err.(*core.Error); ok && cerr.Message == "dynamodb_expr_key_not_equality" {
		return core.New(core.INVALID_QUERY, "dynamodb_mutate_update_where_not_key")
	}
	return err
}

func isConditionalCheckFailed(err error) bool {
	var ac awsErrorView
	if !errors.As(err, &ac) {
		return false
	}
	return ac.ErrorCode() == "ConditionalCheckFailedException"
}

func (a *DynamoDBAdapter) buildMutateResult(m core.Mutation, rowCount int64) core.Result {
	return core.Result{
		ResultID:       "dynamo-mutate-" + m.Verb.String() + "-" + strconv.FormatInt(rowCount, 10),
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
	}
}
