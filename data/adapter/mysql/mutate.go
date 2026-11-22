package mysql

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func execMyMutate(ctx context.Context, conn core.Connection, m core.Mutation, a *MySQLAdapter) (core.Result, error) {
	if a.cfg.ReadOnly {
		return core.Result{}, core.New(core.INVALID_QUERY, "read_only_source")
	}

	mc, ok := conn.(*myConnection)
	if !ok {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(
			core.New(core.INTERNAL_ERROR, "mutate_wrong_connection_type"),
		)
	}
	if mc.isClosed() {
		return core.Result{}, myConnectionClosed
	}

	driverConn := mc.driverConn

	// MAX_EXECUTION_TIME only applies to SELECT, so the KILL QUERY watchdog is the only DML cancel.
	stop := a.WatchCancel(ctx, mc.id)
	defer stop()

	sqlText, args, err := BuildMutateSQL(m)
	if err != nil {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}

	rowsAffected, err := driverConn.ExecContext(ctx, sqlText, args...)
	if err != nil {
		// Before translating, so the poison detector sees the native error number.
		a.recordMyPoisonError(mc.id, err)
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}

	return core.Result{
		ResultID:       fmt.Sprintf("mysql-mutate-%s", mc.id),
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowsAffected,
	}, nil
}
