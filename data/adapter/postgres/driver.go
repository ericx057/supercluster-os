package postgres

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type Driver interface {
	Acquire(ctx context.Context) (Conn, error)
	Close() error
	Stat() PoolStat
	Cancel(ctx context.Context, pid uint32) error
}

type PoolStat struct {
	AcquiredConns int32
	MaxConns      int32
	IdleConns     int32
	TotalConns    int32
}

type Conn interface {
	ID() string
	PID() uint32
	Release()
	Exec(ctx context.Context, sql string, args []any) (int64, error)
	Query(ctx context.Context, sql string, args []any) (Rows, error)
	BeginTx(ctx context.Context, opts base.TxnOptions) (Tx, error)
	Prepare(ctx context.Context, name, sql string) error
}

type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Values() ([]any, error)
	Err() error
	Close() error
	FieldDescriptions() []FieldDescription
}

type FieldDescription struct {
	Name     string
	TypeOID  uint32
	TypeName string
}

type Tx interface {
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
	Exec(ctx context.Context, sql string, args []any) (int64, error)
	Query(ctx context.Context, sql string, args []any) (Rows, error)
}
