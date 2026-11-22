package mongodb

import (
	"context"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *MongoDBAdapter) Aggregate(ctx context.Context, conn core.Connection, agg core.Aggregation) (core.Result, error) {
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.Result{}, core.New(core.INTERNAL_ERROR, "aggregate_wrong_connection_type")
	}
	if mc.closed.Load() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "connection_closed")
	}
	if agg.Target == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "aggregate_target_empty")
	}
	if agg.Target == canaryMissingTarget {
		return core.Result{}, core.New(core.SCHEMA_NOT_FOUND, "target_not_found")
	}

	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, agg.Target, nil, nil)
	if !allow {
		return core.Result{}, gateErr
	}
	if directives.mandatesFiltering() {
		return core.Result{}, core.New(core.FEATURE_DISABLED,
			"mongodb: aggregate cannot enforce mandated row filter/redaction over reshaped pipeline output")
	}

	if err := a.AggregationWhitelist().Check(agg); err != nil {
		return core.Result{}, err
	}

	pipeline, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		return core.Result{}, err
	}

	opts := AggregateOptions{
		MaxTime: resolveMaxTime(agg.Deadline, mc.cfg.StatementTimeout),
	}

	if err := a.admission.Acquire(ctx); err != nil {
		return core.Result{}, err
	}
	defer a.admission.Release()

	return a.execAggregate(ctx, mc, agg, pipeline, opts)
}

func (a *MongoDBAdapter) execAggregate(
	ctx context.Context,
	mc *mongoConnection,
	agg core.Aggregation,
	pipeline []map[string]any,
	opts AggregateOptions,
) (core.Result, error) {
	coll := mc.db.Collection(agg.Target)
	cursor, err := coll.Aggregate(ctx, pipeline, opts)
	if err != nil {
		a.recordPoison(mc.id, err)
		return core.Result{}, a.errs.Wrap(err)
	}
	defer func() { _ = cursor.Close(context.Background()) }()

	threshold := a.StreamThreshold()
	var rowCount int64
	truncated := false
	for cursor.Next(ctx) {
		rowCount++
		if int(rowCount) >= threshold {
			truncated = true
			break
		}
	}
	if cerr := cursor.Err(); cerr != nil {
		a.recordPoison(mc.id, cerr)
		return core.Result{}, a.errs.Wrap(cerr)
	}

	return core.Result{
		ResultID:       "mongo-agg-" + strconv.FormatInt(rowCount, 10) + "-" + mc.id,
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
		Truncated:      truncated,
		Consistency:    agg.Consistency,
	}, nil
}
