package postgres

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const streamChannelBuffer = 16

var streamSeq atomic.Uint64

func (a *PostgresAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	allow, directives, gateErr := a.runGate(ctx, policy.VerbRead, "", q.Target, q.Projection, queryFilterKeys(q), 0, 0)
	if !allow {
		return nil, gateErr
	}

	// Excluded columns leave the SELECT and every row, except those an outer plane filters on and strips itself.
	outerPlaneStrips := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})
	projection, projErr := base.StripProjection(q.Projection, directives.RedactColumns, outerPlaneStrips)
	if projErr != nil {
		return nil, projErr
	}
	q.Projection = projection

	if err := a.admission.Acquire(ctx); err != nil {
		return nil, err
	}
	defer a.admission.Release()

	pc, err := acquirePgConn(conn)
	if err != nil {
		return nil, err
	}

	q = mergeRowFilter(q, directives.RowFilter)
	sql, args, err := BuildSelectSQL(q)
	if err != nil {
		return nil, err
	}

	// Counter only: a driver-supplied conn ID could hold characters illegal in a SQL identifier.
	streamNum := streamSeq.Add(1)
	cursorName := fmt.Sprintf("c_%d", streamNum)

	_, err = a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		driverConn := pc.driverConn

		if stErr := a.setStatementTimeout(ctx, driverConn); stErr != nil {
			return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(stErr)
		}

		// WITH HOLD: callers use autocommit connections, where Postgres rejects a plain cursor.
		// The result then materialises server-side, bounded by maxRows and statement_timeout.
		declareSQL := fmt.Sprintf("DECLARE %s CURSOR WITH HOLD FOR %s", cursorName, sql)
		if _, execErr := driverConn.Exec(ctx, declareSQL, args); execErr != nil {
			return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(execErr)
		}

		return core.Result{
			ResultID:       fmt.Sprintf("pg-stream-%s-%d", pc.id, streamNum),
			AdapterID:      a.ID(),
			AdapterVersion: a.Version(),
		}, nil
	})
	if err != nil {
		return nil, err
	}

	cursor := &pgCursor{
		conn:       pc.driverConn,
		cursorName: cursorName,
		errs:       a.BaseAdapter.ErrMap(),
	}

	out, errCh := base.StreamFromCursor(ctx, cursor, base.StreamOptions{
		ChannelBuffer: streamChannelBuffer,
	})

	return base.DropColumns(&pgResultStream{
		out:    out,
		errCh:  errCh,
		cursor: cursor,
	}, directives.RedactColumns, outerPlaneStrips...)
}

type pgCursor struct {
	conn       Conn
	cursorName string
	errs       *base.ErrMap
	columns    []string
	currentRow []any
	done       bool
	err        error
}

func (c *pgCursor) Next(ctx context.Context) bool {
	if c.done {
		return false
	}
	fetchSQL := fmt.Sprintf("FETCH FORWARD 1 FROM %s", c.cursorName)
	rows, err := c.conn.Query(ctx, fetchSQL, nil)
	if err != nil {
		c.err = c.errs.WrapTranslate(err)
		c.done = true
		return false
	}
	defer rows.Close()

	if !rows.Next() {
		c.done = true
		if rErr := rows.Err(); rErr != nil {
			c.err = c.errs.WrapTranslate(rErr)
		}
		return false
	}

	if c.columns == nil {
		fds := rows.FieldDescriptions()
		cols := make([]string, len(fds))
		for i, fd := range fds {
			cols[i] = fd.Name
		}
		c.columns = cols
	}

	vals, err := rows.Values()
	if err != nil {
		c.err = c.errs.WrapTranslate(err)
		c.done = true
		return false
	}
	c.currentRow = vals
	return true
}

func (c *pgCursor) Row() []any { return c.currentRow }

func (c *pgCursor) Err() error { return c.err }

func (c *pgCursor) Close() error {
	if c.conn == nil {
		return nil
	}
	closeSQL := fmt.Sprintf("CLOSE %s", c.cursorName)
	_, err := c.conn.Exec(context.Background(), closeSQL, nil)
	c.conn = nil
	if err != nil {
		return c.errs.WrapTranslate(err)
	}
	return nil
}

var _ base.RelationalCursor = (*pgCursor)(nil)

type pgResultStream struct {
	out        <-chan []any
	errCh      <-chan error
	cursor     *pgCursor
	columns    []string
	currentRow []any
	termErr    error
	done       bool
}

func (s *pgResultStream) Next(ctx context.Context) bool {
	if s.done {
		return false
	}
	select {
	case row, ok := <-s.out:
		if !ok {
			s.done = true
			s.termErr = <-s.errCh
			return false
		}
		s.currentRow = row

		if s.columns == nil {
			s.columns = s.cursor.columns
		}
		return true
	case <-ctx.Done():
		s.done = true
		s.termErr = core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		return false
	}
}

func (s *pgResultStream) Err() error { return s.termErr }

func (s *pgResultStream) Close() error {
	for {
		select {
		case _, ok := <-s.out:
			if !ok {
				return nil
			}
		default:
			return nil
		}
	}
}

func (s *pgResultStream) Columns() []string { return s.columns }

func (s *pgResultStream) Row() []any { return s.currentRow }

var _ core.RowReader = (*pgResultStream)(nil)
