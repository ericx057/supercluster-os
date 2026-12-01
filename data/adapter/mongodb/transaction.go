package mongodb

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *MongoDBAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.New(core.INTERNAL_ERROR, "transaction_wrong_connection_type")
	}

	// Gated as a write: a caller who may not write must not obtain a write-capable scope.
	if allow, _, gateErr := a.runGate(ctx, policy.VerbWrite, "", nil, nil); !allow {
		return gateErr
	}

	a.mu.Lock()
	client := a.client
	a.mu.Unlock()
	if client == nil {
		return core.New(core.INTERNAL_ERROR, "transaction_client_not_connected")
	}

	session, err := client.StartSession()
	if err != nil {
		return a.errs.Wrap(err)
	}
	defer session.EndSession(ctx)

	txnOpts := TransactionOptions{
		ReadConcern:  "snapshot",
		WriteConcern: "majority",
		ReadOnly:     mc.cfg.ReadOnly,
	}
	if err := session.StartTransaction(txnOpts); err != nil {
		return a.errs.Wrap(err)
	}

	txnConn := &mongoTxnConnection{base: mc, readOnly: txnOpts.ReadOnly}
	txCtx := session.Bind(ctx)

	closureErr := fn(txCtx, txnConn)
	if closureErr != nil {
		if abortErr := session.AbortTransaction(txCtx); abortErr != nil {
			return fmt.Errorf("%w (abort: %v)", closureErr, abortErr)
		}
		return closureErr
	}
	if commitErr := session.CommitTransaction(txCtx); commitErr != nil {
		return a.errs.Wrap(commitErr)
	}
	return nil
}

type mongoTxnConnection struct {
	base     *mongoConnection
	readOnly bool
}

func (c *mongoTxnConnection) ID() string { return c.base.ID() }

func (c *mongoTxnConnection) Close() error { return c.base.Close() }

var _ core.Connection = (*mongoTxnConnection)(nil)
