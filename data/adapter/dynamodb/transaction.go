package dynamodb

import (
	"context"
	"errors"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// AWS hard cap per TransactWriteItems call.
const dynamoTxnMaxItems = 100

type Tx interface {
	// record must contain the full primary key. The first op fixes the table.
	Insert(target string, record map[string]core.FilterValue) error

	// where must be a pure primary-key equality.
	Update(target string, where core.FilterDoc, record map[string]core.FilterValue) error

	// where must be a pure primary-key equality.
	Delete(target string, where core.FilterDoc) error
}

func (a *DynamoDBAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_foreign_connection")
	}
	if dc.closed.Load() {
		return core.New(core.SOURCE_UNAVAILABLE, "dynamodb_transaction_connection_closed")
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}

	// Gated as a write at open: a caller who may not write must not obtain an atomic batch.
	if _, gateErr := a.runGate(ctx, policy.VerbWrite, "", nil, nil); gateErr != nil {
		return gateErr
	}

	if err := a.admission.Acquire(ctx); err != nil {
		return err
	}
	defer a.admission.Release()

	tx := &dynamoTx{
		base: dc,
		cfg:  a.cfg,
	}

	// The panic value never reaches the agent-visible Message.
	closureErr := runFnWithRecover(ctx, fn, tx)
	if closureErr != nil {
		return a.errs.Wrap(closureErr)
	}

	if err := ctx.Err(); err != nil {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}

	if len(tx.items) == 0 {
		return nil
	}

	armedCtx, releaseTimer := a.cancel.Arm(ctx)
	defer releaseTimer()
	out, err := dc.client.TransactWriteItems(armedCtx, TransactWriteItemsInput{Items: tx.items})
	if err != nil {
		if a.poison.Observe(err) {
			a.markClientPoisoned()
		}
		return a.translateTxnError(err)
	}
	a.poison.Reset()
	for i := range out.ConsumedCapacity {
		a.capacity.Report(ctx, &out.ConsumedCapacity[i])
	}
	return nil
}

// Recovers only around fn, so a panic in the SDK call is not swallowed.
func runFnWithRecover(ctx context.Context, fn core.TxnFunc, tx *dynamoTx) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = core.New(core.INTERNAL_ERROR, "dynamodb_transaction_panic_in_fn")
		}
	}()
	return fn(ctx, tx)
}

func (a *DynamoDBAdapter) translateTxnError(err error) error {
	if !isTransactionCanceled(err) {
		return a.errs.Wrap(err)
	}

	reasons := extractCancellationReasons(err)
	if len(reasons) == 0 {
		return a.errs.Wrap(err)
	}

	// Reasons align with the input items; "None" marks items that did not fail,
	// so the first other reason is the cause.
	firstIdx, firstReason := firstFailedReason(reasons)
	if firstReason == "" {
		return a.errs.Wrap(err)
	}

	code, token := translateCancelReason(firstReason)
	wrapped := core.Wrap(code, err,
		core.Field{Key: "transaction_item_index", Value: strconv.Itoa(firstIdx)},
	)
	wrapped.Message = token
	return wrapped
}

// core has no CONFLICT code; conflicts map to INVALID_QUERY as in errmap.go.
func translateCancelReason(reason string) (core.ErrorCode, string) {
	switch reason {
	case "ConditionalCheckFailed":
		return core.INVALID_QUERY, "dynamodb_transaction_conditional_check_failed"
	case "TransactionConflict":
		return core.INVALID_QUERY, "dynamodb_transaction_concurrent_conflict"
	case "ProvisionedThroughputExceeded":
		return core.RATE_LIMITED, "dynamodb_transaction_throughput_exceeded"
	case "ItemCollectionSizeLimitExceeded":
		return core.RESULT_TOO_LARGE, "dynamodb_transaction_item_collection_size_exceeded"
	}
	return core.INVALID_QUERY, "dynamodb_transaction_canceled"
}

func firstFailedReason(reasons []string) (int, string) {
	for i, r := range reasons {
		if r != "" && r != "None" {
			return i, r
		}
	}
	return -1, ""
}

func isTransactionCanceled(err error) bool {
	var ac awsErrorView
	if !errors.As(err, &ac) {
		return false
	}
	return ac.ErrorCode() == "TransactionCanceledException"
}

func extractCancellationReasons(err error) []string {
	var v cancellationReasonsView
	if !errors.As(err, &v) {
		return nil
	}
	return v.CancellationReasons()
}

// Not goroutine-safe: the closure owns the handle.
type dynamoTx struct {
	base *dynamoConnection
	cfg  DynamoConfig

	firstTable string

	items []TransactWriteItem
}

func (t *dynamoTx) ID() string { return t.base.ID() }

// The dispatcher owns the underlying connection.
func (t *dynamoTx) Close() error { return nil }

func (t *dynamoTx) Insert(target string, record map[string]core.FilterValue) error {
	if err := t.checkTableAndCap(target); err != nil {
		return err
	}
	ks, ok := t.cfg.KeySchemas[target]
	if !ok || ks.PKName == "" {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_key_schema_missing")
	}
	if len(record) == 0 {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_insert_empty_record")
	}
	item, err := recordToItem(record)
	if err != nil {
		return err
	}
	t.items = append(t.items, TransactWriteItem{
		Put: &PutItemInput{
			TableName: target,
			Item:      item,
		},
	})
	return nil
}

func (t *dynamoTx) Update(target string, where core.FilterDoc, record map[string]core.FilterValue) error {
	if err := t.checkTableAndCap(target); err != nil {
		return err
	}
	ks, ok := t.cfg.KeySchemas[target]
	if !ok || ks.PKName == "" {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_key_schema_missing")
	}
	key, err := BuildKey(where, ks.PKName, ks.SKName)
	if err != nil {
		return rewriteWhereNotKey(err)
	}
	expr, names, values, err := BuildUpdate(record)
	if err != nil {
		return err
	}
	t.items = append(t.items, TransactWriteItem{
		Update: &UpdateItemInput{
			TableName:                 target,
			Key:                       key,
			UpdateExpression:          expr,
			ExpressionAttributeNames:  names,
			ExpressionAttributeValues: values,
		},
	})
	return nil
}

func (t *dynamoTx) Delete(target string, where core.FilterDoc) error {
	if err := t.checkTableAndCap(target); err != nil {
		return err
	}
	ks, ok := t.cfg.KeySchemas[target]
	if !ok || ks.PKName == "" {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_key_schema_missing")
	}
	key, err := BuildKey(where, ks.PKName, ks.SKName)
	if err != nil {
		return rewriteWhereNotKey(err)
	}
	t.items = append(t.items, TransactWriteItem{
		Delete: &DeleteItemInput{
			TableName: target,
			Key:       key,
		},
	})
	return nil
}

func (t *dynamoTx) checkTableAndCap(target string) error {
	if target == "" {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_target_empty")
	}
	if !tableAllowed(t.cfg.Tables, target) {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_unknown_table")
	}
	if t.firstTable == "" {
		t.firstTable = target
	} else if t.firstTable != target {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_single_table_only")
	}
	if len(t.items) >= dynamoTxnMaxItems {
		return core.New(core.INVALID_QUERY, "dynamodb_transaction_too_many_items")
	}
	return nil
}

var (
	_ Tx              = (*dynamoTx)(nil)
	_ core.Connection = (*dynamoTx)(nil)
)
