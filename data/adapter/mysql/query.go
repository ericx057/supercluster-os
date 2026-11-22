package mysql

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func execMyQuery(ctx context.Context, conn core.Connection, q core.Query, a *MySQLAdapter) (core.Result, error) {
	mc, ok := conn.(*myConnection)
	if !ok {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(
			core.New(core.INTERNAL_ERROR, "query_wrong_connection_type"),
		)
	}
	if mc.isClosed() {
		return core.Result{}, myConnectionClosed
	}

	driverConn := mc.driverConn

	stop := a.WatchCancel(ctx, mc.id)
	defer stop()

	sqlText, args, err := BuildSelectSQL(q)
	if err != nil {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}

	sqlText = injectMaxExecutionTime(sqlText, a.statementTimeoutMS())

	// MySQL prepared statements are anonymous; the cached value only records that PREPARE ran.
	if _, cached := a.PrepStmts().Get(mc.id, sqlText); !cached {
		if prepErr := driverConn.PrepareContext(ctx, sqlText); prepErr != nil {
			return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(prepErr)
		}
		a.PrepStmts().Set(mc.id, sqlText, true)
	}

	rows, err := driverConn.QueryContext(ctx, sqlText, args...)
	if err != nil {
		// Before translating, so the poison detector sees the native error number.
		a.recordMyPoisonError(mc.id, err)
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}
	defer func() { _ = rows.Close() }()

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
	if rowsErr := rows.Err(); rowsErr != nil {
		return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(rowsErr)
	}

	return core.Result{
		ResultID:       fmt.Sprintf("mysql-result-%s", mc.id),
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       rowCount,
		Truncated:      truncated,
		Consistency:    q.Consistency,
	}, nil
}

func injectMaxExecutionTime(sql string, ms int64) string {
	const selectKeyword = "select"

	i := 0
	for i < len(sql) && isSQLSpace(rune(sql[i])) {
		i++
	}
	if i+len(selectKeyword) > len(sql) {
		return sql
	}
	if !strings.EqualFold(sql[i:i+len(selectKeyword)], selectKeyword) {
		return sql
	}
	end := i + len(selectKeyword)
	// Word boundary: SELECTX or SELECT_count must not receive the hint mid-token.
	if end < len(sql) {
		next := rune(sql[end])
		if !isSQLSpace(next) && next != '(' {
			return sql
		}
	}
	hint := " /*+ MAX_EXECUTION_TIME(" + strconv.FormatInt(ms, 10) + ") */"
	return sql[:end] + hint + sql[end:]
}

func isSQLSpace(r rune) bool {
	return r == ' ' || r == '\t' || r == '\n' || r == '\r'
}
