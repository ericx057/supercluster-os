//go:build snowflake_sdk

package snowflake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"testing"
)

type silentDriver struct{}

func (silentDriver) Open(string) (driver.Conn, error) { return silentConn{}, nil }

type silentConn struct{}

func (silentConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (silentConn) Close() error                        { return nil }
func (silentConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }
func (silentConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return silentRows{}, nil
}

type silentRows struct{}

func (silentRows) Columns() []string         { return []string{"c"} }
func (silentRows) Close() error              { return nil }
func (silentRows) Next([]driver.Value) error { return io.EOF }

func TestSubmitJob_EmptyQueryIDIsError(t *testing.T) {
	sql.Register("snowflake_silent", silentDriver{})
	db, err := sql.Open("snowflake_silent", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &SDKDriver{db: db}
	if _, err := s.SubmitJob(context.Background(), SubmitRequest{SQL: "SELECT 1"}); err == nil {
		t.Fatal("SubmitJob with no QueryID must fail")
	}
}
