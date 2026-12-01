package mysql

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *MySQLAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	// Gated as a write: a caller who may not write must not obtain a write-capable scope.
	if allow, gateErr := a.runGate(ctx, policy.VerbWrite, ""); !allow {
		return gateErr
	}

	if a.admission != nil {
		if err := a.admission.Acquire(ctx); err != nil {
			return err
		}
		defer a.admission.Release()
	}

	if conn == nil {
		return core.New(core.INVALID_QUERY, "txn_nil_connection")
	}
	source := conn.ID()

	m := core.Mutation{
		Verb:   core.MutationVerbUnspecified,
		Source: source,
		Target: "<txn>",
	}

	txnOpts := base.TxnOptions{ReadOnly: a.cfg.ReadOnly}

	_, err := a.WrapMutate(ctx, m, func(ctx context.Context) (core.Result, error) {
		runErr := a.RunTxn(ctx, conn, txnOpts, func(ctx context.Context, _ base.RelationalTx) error {
			return fn(ctx, conn)
		})
		return core.Result{
			ResultID:       fmt.Sprintf("my-txn-%s", source),
			AdapterID:      a.ID(),
			AdapterVersion: a.Version(),
		}, runErr
	})
	return err
}
