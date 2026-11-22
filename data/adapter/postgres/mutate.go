package postgres

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func execMutate(ctx context.Context, conn core.Connection, m core.Mutation, a *PostgresAdapter) (core.Result, error) {
	if a.cfg.ReadOnly {
		return core.Result{}, core.New(core.INVALID_QUERY, "read_only_source")
	}

	pc, err := acquirePgConn(conn)
	if err != nil {
		return core.Result{}, err
	}

	driverConn := pc.driverConn

	stop := a.WatchCancel(ctx, pc.id)
	defer stop()

	if err := a.setStatementTimeout(ctx, driverConn); err != nil {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}

	sql, args, err := BuildMutateSQL(m)
	if err != nil {
		return core.Result{}, err
	}

	rowsAffected, err := driverConn.Exec(ctx, sql, args)
	if err != nil {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}

	return core.Result{
		ResultID:       fmt.Sprintf("pg-mutate-%s", pc.id),
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowsAffected,
	}, nil
}
