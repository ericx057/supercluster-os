package postgres

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func execQuery(ctx context.Context, conn core.Connection, q core.Query, a *PostgresAdapter) (core.Result, error) {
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

	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		return core.Result{}, err
	}

	stmtName := PrepStmtName(sql)
	if _, cached := a.PrepStmts().Get(pc.id, sql); !cached {
		if prepErr := driverConn.Prepare(ctx, stmtName, sql); prepErr != nil {
			return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(prepErr)
		}

		a.PrepStmts().Set(pc.id, sql, stmtName)
	}

	rows, err := driverConn.Query(ctx, sql, args)
	if err != nil {
		a.recordPoisonError(pc.id, err)
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}
	defer rows.Close()

	threshold := a.StreamThreshold()
	var rowCount int64
	truncated := false
	for rows.Next() {
		rowCount++
		if int(rowCount) >= threshold {
			truncated = true
			break
		}
	}
	if err := rows.Err(); err != nil {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}

	return core.Result{
		ResultID:       fmt.Sprintf("pg-result-%s", pc.id),
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
		Truncated:      truncated,
		Consistency:    q.Consistency,
	}, nil
}
