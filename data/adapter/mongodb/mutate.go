package mongodb

import (
	"context"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *MongoDBAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	verb := policy.VerbWrite
	if m.Verb == core.MutationVerbDelete {
		verb = policy.VerbDelete
	}
	if allow, _, gateErr := a.runGate(ctx, verb, m.Target, nil, policy.FilterKeys(m.Conditions.Root)); !allow {
		return core.Result{}, gateErr
	}
	if tc, ok := conn.(*mongoTxnConnection); ok {
		if tc.readOnly {
			return core.Result{}, core.New(
				core.PERMISSION_DENIED,
				"mutate_denied_read_only_transaction",
			)
		}
		conn = tc.base
	}
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.Result{}, core.New(core.INTERNAL_ERROR, "mutate_wrong_connection_type")
	}
	if mc.closed.Load() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	if mc.cfg.ReadOnly {
		return core.Result{}, core.New(core.PERMISSION_DENIED, "mutate_denied_read_only")
	}
	if m.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "mutate_target_empty")
	}
	if m.Target == canaryMissingTarget {
		return core.Result{}, core.New(core.SCHEMA_NOT_FOUND, "target_not_found")
	}
	if m.IdempotencyKey == "" {
		return core.Result{}, core.New(
			core.INVALID_QUERY,
			"mutate_idempotency_key_required",
		)
	}
	if m.Verb == core.MutationVerbUnspecified {
		return core.Result{}, core.New(core.INVALID_QUERY, "mutate_verb_unspecified")
	}

	if err := core.RequireMutationConditions(m); err != nil {
		return core.Result{}, err
	}

	filter, err := BuildFilterBSON(m.Conditions)
	if err != nil {
		return core.Result{}, err
	}

	record, err := unwrapRecord(m.Record)
	if err != nil {
		return core.Result{}, err
	}

	opts := WriteOptions{
		MaxTime: resolveMaxTime(m.Deadline, mc.cfg.StatementTimeout),
	}

	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	return a.WrapMutate(ctx, m, func(ctx context.Context) (core.Result, error) {
		return a.execMutate(ctx, mc, m, filter, record, opts)
	})
}

func (a *MongoDBAdapter) execMutate(
	ctx context.Context,
	mc *mongoConnection,
	m core.Mutation,
	filter map[string]any,
	record map[string]any,
	opts WriteOptions,
) (core.Result, error) {
	coll := mc.db.Collection(m.Target)
	var rowCount int64

	switch m.Verb {
	case core.MutationVerbInsert:
		res, err := coll.InsertOne(ctx, record, opts)
		if err != nil {
			a.recordPoison(mc.id, err)
			return core.Result{}, a.errs.Wrap(err)
		}
		rowCount = res.InsertedCount

	case core.MutationVerbUpdate:
		update := map[string]any{"$set": record}
		res, err := coll.UpdateOne(ctx, filter, update, opts)
		if err != nil {
			a.recordPoison(mc.id, err)
			return core.Result{}, a.errs.Wrap(err)
		}
		rowCount = res.ModifiedCount

	case core.MutationVerbUpsert:
		opts.Upsert = true
		res, err := coll.ReplaceOne(ctx, filter, record, opts)
		if err != nil {
			a.recordPoison(mc.id, err)
			return core.Result{}, a.errs.Wrap(err)
		}
		if res.UpsertedID != nil {
			rowCount = 1
		} else {
			rowCount = res.ModifiedCount
		}

	case core.MutationVerbDelete:
		res, err := coll.DeleteOne(ctx, filter, opts)
		if err != nil {
			a.recordPoison(mc.id, err)
			return core.Result{}, a.errs.Wrap(err)
		}
		rowCount = res.DeletedCount

	default:
		return core.Result{}, core.New(core.INVALID_QUERY, "mutate_verb_unsupported")
	}

	return core.Result{
		ResultID:       "mongo-mutate-" + strconv.FormatInt(rowCount, 10) + "-" + mc.id,
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
		Consistency:    core.ConsistencyStrong,
	}, nil
}

func unwrapRecord(in map[string]core.FilterValue) (map[string]any, error) {
	if len(in) == 0 {
		return map[string]any{}, nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		if k == "" {
			return nil, core.New(core.INVALID_QUERY, "mutate_record_empty_field")
		}
		// A "$where" key would smuggle a server-side script past the typed record.
		if k[0] == '$' {
			return nil, core.New(core.INVALID_QUERY, "mutate_record_forbidden_field_prefix")
		}
		val, ok := core.UnwrapPlaintext(v)
		if !ok && v.Kind() == core.FilterKindUnspecified {
			return nil, core.New(core.INVALID_QUERY, "mutate_record_value_unspecified")
		}
		out[k] = val
	}
	return out, nil
}
