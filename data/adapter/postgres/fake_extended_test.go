package postgres

import (
	"context"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type scriptableDriver struct {
	mu          sync.Mutex
	cancelPIDs  []uint32
	conns       []*scriptableConn
	connFactory func() *scriptableConn
}

func (d *scriptableDriver) Acquire(_ context.Context) (Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var c *scriptableConn
	if d.connFactory != nil {
		c = d.connFactory()
	} else {
		c = &scriptableConn{}
	}
	d.conns = append(d.conns, c)
	return c, nil
}

func (d *scriptableDriver) Close() error { return nil }

func (d *scriptableDriver) Stat() PoolStat { return PoolStat{MaxConns: 10} }

func (d *scriptableDriver) Cancel(_ context.Context, pid uint32) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cancelPIDs = append(d.cancelPIDs, pid)
	return nil
}

func (d *scriptableDriver) wasCancelledWith(pid uint32) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, p := range d.cancelPIDs {
		if p == pid {
			return true
		}
	}
	return false
}

func (d *scriptableDriver) lastConn() *scriptableConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.conns) == 0 {
		return nil
	}
	return d.conns[len(d.conns)-1]
}

var _ Driver = (*scriptableDriver)(nil)

type scriptableConn struct {
	mu           sync.Mutex
	id           string
	pid          uint32
	execSQLs     []string
	querySQLs    []string
	prepareSQLs  []string
	prepareNames []string
	scriptedRows Rows
	execErr      error
	queryErr     error
	prepareErr   error
}

func (c *scriptableConn) ID() string  { return c.id }
func (c *scriptableConn) PID() uint32 { return c.pid }
func (c *scriptableConn) Release()    {}

func (c *scriptableConn) Exec(_ context.Context, sql string, _ []any) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.execSQLs = append(c.execSQLs, sql)
	if c.execErr != nil {
		return 0, c.execErr
	}
	return 1, nil
}

func (c *scriptableConn) Query(_ context.Context, sql string, _ []any) (Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.querySQLs = append(c.querySQLs, sql)
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	if c.scriptedRows != nil {
		r := c.scriptedRows
		c.scriptedRows = nil
		return r, nil
	}
	return &fakeRows{}, nil
}

func (c *scriptableConn) BeginTx(_ context.Context, _ base.TxnOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *scriptableConn) Prepare(_ context.Context, name, sql string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prepareNames = append(c.prepareNames, name)
	c.prepareSQLs = append(c.prepareSQLs, sql)
	return c.prepareErr
}

func (c *scriptableConn) sawExecSQL(want string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.execSQLs {
		if s == want {
			return true
		}
	}
	return false
}

func (c *scriptableConn) prepareCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.prepareSQLs)
}
