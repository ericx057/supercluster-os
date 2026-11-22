package mysql

import (
	"context"
)

type Driver interface {
	Open(ctx context.Context, cfg MyConfig) (Pool, error)
	Tag() string
}

type Pool interface {
	Acquire(ctx context.Context) (Conn, error)
	Stat() PoolStat
	Close(ctx context.Context) error
}

type PoolStat struct {
	AcquiredConns int32
	MaxConns      int32
	IdleConns     int32
	TotalConns    int32
}

type Conn interface {
	ConnID() uint64
	ExecContext(ctx context.Context, query string, args ...any) (int64, error)
	QueryContext(ctx context.Context, query string, args ...any) (Rows, error)
	PrepareContext(ctx context.Context, query string) error
	BeginTx(ctx context.Context, opts TxOptions) (Tx, error)
	Close() error
}

type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Columns() ([]string, error)
	Close() error
	Err() error
}

type TxOptions struct {
	Isolation IsolationLevel
	ReadOnly  bool
}

type IsolationLevel int

const (
	IsoUnspecified IsolationLevel = iota
	IsoReadUncommitted
	IsoReadCommitted
	IsoRepeatableRead
	IsoSerializable
)

func (l IsolationLevel) String() string {
	switch l {
	case IsoReadUncommitted:
		return "READ UNCOMMITTED"
	case IsoReadCommitted:
		return "READ COMMITTED"
	case IsoRepeatableRead:
		return "REPEATABLE READ"
	case IsoSerializable:
		return "SERIALIZABLE"
	default:
		return "UNSPECIFIED"
	}
}

type Tx interface {
	ExecContext(ctx context.Context, query string, args ...any) (int64, error)
	QueryContext(ctx context.Context, query string, args ...any) (Rows, error)
	Commit() error
	Rollback() error
}
