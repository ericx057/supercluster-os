package zendesk

import (
	"context"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/postgres"
)

type fakePgDriver struct{}

func (fakePgDriver) Acquire(context.Context) (postgres.Conn, error) { return &fakePgConn{}, nil }
func (fakePgDriver) Close() error                                   { return nil }
func (fakePgDriver) Stat() postgres.PoolStat                        { return postgres.PoolStat{MaxConns: 10} }
func (fakePgDriver) Cancel(context.Context, uint32) error           { return nil }

type fakePgConn struct{}

func (c *fakePgConn) ID() string  { return "zendesk-fake-conn" }
func (c *fakePgConn) PID() uint32 { return 0 }
func (c *fakePgConn) Release()    {}

func (c *fakePgConn) Exec(_ context.Context, sql string, _ []any) (int64, error) {
	if err := canarySQLCheck(sql); err != nil {
		return 0, err
	}
	return 1, nil
}

func (c *fakePgConn) Query(_ context.Context, sql string, _ []any) (postgres.Rows, error) {
	if err := canarySQLCheck(sql); err != nil {
		return nil, err
	}
	return &fakePgRows{}, nil
}

func (c *fakePgConn) BeginTx(context.Context, base.TxnOptions) (postgres.Tx, error) {
	return &fakePgTx{}, nil
}
func (c *fakePgConn) Prepare(context.Context, string, string) error { return nil }

type fakePgRows struct{}

func (r *fakePgRows) Next() bool                                     { return false }
func (r *fakePgRows) Scan(...any) error                              { return nil }
func (r *fakePgRows) Values() ([]any, error)                         { return nil, nil }
func (r *fakePgRows) Err() error                                     { return nil }
func (r *fakePgRows) Close() error                                   { return nil }
func (r *fakePgRows) FieldDescriptions() []postgres.FieldDescription { return nil }

type fakePgTx struct{}

func (t *fakePgTx) Commit(context.Context) error                       { return nil }
func (t *fakePgTx) Rollback(context.Context) error                     { return nil }
func (t *fakePgTx) Exec(context.Context, string, []any) (int64, error) { return 0, nil }
func (t *fakePgTx) Query(context.Context, string, []any) (postgres.Rows, error) {
	return &fakePgRows{}, nil
}

type fakePgError struct{ state string }

func (e *fakePgError) SQLState() string { return e.state }
func (e *fakePgError) Error() string    { return "pgerr:" + e.state }

func canarySQLCheck(sql string) error {
	if strings.Contains(sql, `"missing"`) {
		return &fakePgError{state: "42P01"}
	}
	return nil
}

var (
	_ postgres.Driver = fakePgDriver{}
	_ postgres.Conn   = (*fakePgConn)(nil)
	_ postgres.Rows   = (*fakePgRows)(nil)
	_ postgres.Tx     = (*fakePgTx)(nil)
)
