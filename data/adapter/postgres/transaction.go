package postgres

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func isolationSQL(iso base.IsolationLevel) string {
	switch iso {
	case base.IsoReadUncommitted:
		return "READ UNCOMMITTED"
	case base.IsoReadCommitted:
		return "READ COMMITTED"
	case base.IsoRepeatableRead:
		return "REPEATABLE READ"
	case base.IsoSerializable:
		return "SERIALIZABLE"
	default:
		return "READ COMMITTED"
	}
}

func (a *PostgresAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	if allow, _, gateErr := a.runGate(ctx, policy.VerbWrite, "", "", nil, nil, 0, 0); !allow {
		return gateErr
	}
	if a.admission != nil {
		if err := a.admission.Acquire(ctx); err != nil {
			return err
		}
		defer a.admission.Release()
	}

	source := sourceFromConn(conn)
	syntheticMutation := core.Mutation{
		Verb:   core.MutationVerbUnspecified,
		Source: source,
		Target: "<txn>",
	}

	_, err := a.WrapMutate(ctx, syntheticMutation, func(ctx context.Context) (core.Result, error) {
		txnOpts := base.TxnOptions{
			Isolation: base.IsoDefault,
			ReadOnly:  a.cfg.ReadOnly,
		}

		runErr := a.RunTxn(ctx, conn, txnOpts, func(ctx context.Context, _ base.RelationalTx) error {
			return fn(ctx, conn)
		})
		return core.Result{
			ResultID:       fmt.Sprintf("pg-txn-%s", source),
			AdapterID:      a.ID(),
			AdapterVersion: a.Version(),
		}, runErr
	})
	return err
}
