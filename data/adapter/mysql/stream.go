package mysql

import (
	"context"
	"fmt"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const streamChannelBuffer = 16

func (a *MySQLAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	if allow, gateErr := a.runGate(ctx, policy.VerbRead, q.Target); !allow {
		return nil, gateErr
	}
	if err := a.admission.Acquire(ctx); err != nil {
		return nil, err
	}

	releaseAdmission := a.admission.Release
	defer func() {
		if releaseAdmission != nil {
			releaseAdmission()
		}
	}()

	mc, err := acquireMyConn(conn)
	if err != nil {
		return nil, err
	}

	driverConn := mc.driverConn

	sqlText, args, err := BuildSelectSQL(q)
	if err != nil {
		return nil, a.BaseAdapter.ErrMap().WrapTranslate(err)
	}
	sqlText = injectMaxExecutionTime(sqlText, a.statementTimeoutMS())

	stopWatchdog := a.WatchCancel(ctx, mc.id)
	defer func() {
		if stopWatchdog != nil {
			stopWatchdog()
		}
	}()

	var rows Rows
	_, err = a.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		if _, cached := a.PrepStmts().Get(mc.id, sqlText); !cached {
			if prepErr := driverConn.PrepareContext(ctx, sqlText); prepErr != nil {
				return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(prepErr)
			}
			a.PrepStmts().Set(mc.id, sqlText, true)
		}

		r, qErr := driverConn.QueryContext(ctx, sqlText, args...)
		if qErr != nil {
			a.recordMyPoisonError(mc.id, qErr)
			return core.Result{}, a.BaseAdapter.ErrMap().WrapTranslate(qErr)
		}
		rows = r
		return core.Result{
			ResultID:       fmt.Sprintf("mysql-stream-%s", mc.id),
			AdapterID:      a.ID(),
			AdapterVersion: a.Version(),
			Consistency:    q.Consistency,
		}, nil
	})
	if err != nil {
		return nil, err
	}
	if rows == nil {
		return nil, core.New(core.INTERNAL_ERROR, "stream_nil_rows")
	}

	cursor := &myCursor{
		rows: rows,
		errs: a.BaseAdapter.ErrMap(),
	}
	out, errCh := base.StreamFromCursor(ctx, cursor, base.StreamOptions{
		ChannelBuffer: streamChannelBuffer,
	})

	releaseOnClose := releaseAdmission
	stopWatchdogOnClose := stopWatchdog
	releaseAdmission = nil
	stopWatchdog = nil

	stream := &myResultStream{
		out:    out,
		errCh:  errCh,
		cursor: cursor,
	}
	stream.cleanup = func() {
		if stopWatchdogOnClose != nil {
			stopWatchdogOnClose()
		}
		if releaseOnClose != nil {
			releaseOnClose()
		}
	}
	return stream, nil
}

type myCursor struct {
	rows       Rows
	errs       *base.ErrMap
	scanBuf    []any
	scanPtrs   []any
	currentRow []any
	closeOnce  sync.Once
	err        error
}

// sql.Rows.Next takes no ctx; cancellation arrives via the KILL QUERY watchdog.
func (c *myCursor) Next(_ context.Context) bool {
	if c.err != nil {
		return false
	}
	if !c.rows.Next() {
		return false
	}

	// Lazy: some drivers reject Columns() before the first successful Next.
	if c.scanBuf == nil {
		cols, colErr := c.rows.Columns()
		if colErr != nil {
			c.err = c.errs.WrapTranslate(colErr)
			return false
		}

		n := len(cols)
		if n < 1 {
			n = 1
		}
		c.scanBuf = make([]any, n)
		c.scanPtrs = make([]any, n)
		for i := range c.scanBuf {
			c.scanPtrs[i] = &c.scanBuf[i]
		}
	}
	if scanErr := c.rows.Scan(c.scanPtrs...); scanErr != nil {
		c.err = c.errs.WrapTranslate(scanErr)
		return false
	}

	row := make([]any, len(c.scanBuf))
	copy(row, c.scanBuf)
	c.currentRow = row
	return true
}

func (c *myCursor) Row() []any { return c.currentRow }

func (c *myCursor) Err() error {
	if c.err != nil {
		return c.err
	}
	if rErr := c.rows.Err(); rErr != nil {
		return c.errs.WrapTranslate(rErr)
	}
	return nil
}

func (c *myCursor) Close() error {
	var closeErr error
	c.closeOnce.Do(func() {
		closeErr = c.rows.Close()
	})
	if closeErr != nil {
		return c.errs.WrapTranslate(closeErr)
	}
	return nil
}

var _ base.RelationalCursor = (*myCursor)(nil)

type myResultStream struct {
	out         <-chan []any
	errCh       <-chan error
	cursor      *myCursor
	cleanup     func()
	cleanupOnce sync.Once
	currentRow  []any
	termErr     error
	done        bool
	mu          sync.Mutex
}

func (s *myResultStream) Next(ctx context.Context) bool {
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()

	select {
	case row, ok := <-s.out:
		if !ok {
			var termErr error
			select {
			case e, eok := <-s.errCh:
				if eok {
					termErr = e
				}
			default:
				select {
				case e := <-s.errCh:
					termErr = e
				case <-ctx.Done():
					termErr = core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
				}
			}
			s.finalize(termErr)
			return false
		}
		s.mu.Lock()
		s.currentRow = row
		s.mu.Unlock()
		return true
	case <-ctx.Done():
		s.finalize(core.Wrap(core.QUERY_TIMEOUT, ctx.Err()))
		return false
	}
}

func (s *myResultStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.termErr
}

// Close does not cancel the pump; callers needing a bounded pump lifetime must scope ctx.
func (s *myResultStream) Close() error {
	for {
		select {
		case _, ok := <-s.out:
			if !ok {
				s.finalize(nil)
				return nil
			}
		default:
			s.finalize(nil)
			return nil
		}
	}
}

func (s *myResultStream) finalize(termErr error) {
	s.mu.Lock()
	if !s.done {
		s.done = true
		if s.termErr == nil {
			s.termErr = termErr
		}
	}
	s.mu.Unlock()
	s.cleanupOnce.Do(func() {
		if s.cleanup != nil {
			s.cleanup()
		}
	})
}

var _ core.ResultStream = (*myResultStream)(nil)
