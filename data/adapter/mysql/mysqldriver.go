//go:build integration

package mysql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
)

var (
	_ Driver = (*mysqlDriver)(nil)
	_ Pool   = (*mysqlPool)(nil)
	_ Conn   = (*mysqlConn)(nil)
	_ Rows   = (*mysqlRows)(nil)
	_ Tx     = (*mysqlTx)(nil)
)

const pinnedTLSConfigPrefix = "mysql-pinned-"

var pinSeq atomic.Uint64

type mysqlDriver struct {
	db      *sql.DB
	tlsName string
}

func NewMySQLDriver(ctx context.Context, cfg MyConfig) (Driver, error) {
	mc, err := buildMysqlConfig(cfg)
	if err != nil {
		return nil, err
	}

	var tlsName string
	if cfg.PinnedServerCertSHA256 != "" {
		tlsName = fmt.Sprintf("%s%d", pinnedTLSConfigPrefix, pinSeq.Add(1))
		pin := cfg.PinnedServerCertSHA256
		tlsCfg := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true, //nolint:gosec // leaf-hash verified below
			VerifyConnection: func(cs tls.ConnectionState) error {
				if len(cs.PeerCertificates) == 0 {
					return fmt.Errorf("mysqldriver: no server cert presented for pinning")
				}
				return VerifyPinnedCert(cs.PeerCertificates[0].Raw, pin)
			},
		}
		if err := gomysql.RegisterTLSConfig(tlsName, tlsCfg); err != nil {
			return nil, fmt.Errorf("mysqldriver: register pinned TLS config: %w", err)
		}
		mc.TLSConfig = tlsName
	}

	mc.DialFunc = cfg.DialFunc
	connector, err := gomysql.NewConnector(mc)
	if err != nil {
		if tlsName != "" {
			gomysql.DeregisterTLSConfig(tlsName)
		}
		return nil, fmt.Errorf("mysqldriver: connector: %w", err)
	}
	db := sql.OpenDB(connector)

	if cfg.PoolSize > 0 {
		db.SetMaxOpenConns(cfg.PoolSize)
		idle := cfg.PoolSize
		if cfg.MaxIdleConns > 0 && cfg.MaxIdleConns < idle {
			idle = cfg.MaxIdleConns
		}
		db.SetMaxIdleConns(idle)
	}
	if cfg.MaxLifetime > 0 {
		db.SetConnMaxLifetime(cfg.MaxLifetime)
	}
	if cfg.IdleTimeout > 0 {
		db.SetConnMaxIdleTime(cfg.IdleTimeout)
	}

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		if tlsName != "" {
			gomysql.DeregisterTLSConfig(tlsName)
		}
		return nil, fmt.Errorf("mysqldriver: initial ping: %w", err)
	}

	return &mysqlDriver{db: db, tlsName: tlsName}, nil
}

func buildMysqlConfig(cfg MyConfig) (*gomysql.Config, error) {
	mc := gomysql.NewConfig()
	mc.Net = "tcp"
	mc.Addr = fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	mc.User = cfg.User
	mc.Passwd = cfg.Password
	mc.DBName = cfg.Database
	// Without ParseTime, DATETIME/TIMESTAMP scan as []byte instead of time.Time.
	mc.ParseTime = true
	mc.Loc = time.UTC

	switch cfg.TLSMode {
	case TLSModeUnspecified:
	case TLSModeFalse:
		mc.TLSConfig = "false"
	case TLSModeTrue:
		mc.TLSConfig = "true"
	case TLSModeSkipVerify, TLSModeRequired:
		// The driver has no "required": TLS without CA validation is its skip-verify.
		mc.TLSConfig = "skip-verify"
	case TLSModePreferred:
		mc.TLSConfig = "preferred"
	case TLSModeVerifyCA, TLSModeVerifyFull:
		// The driver folds both into "true"; mc.Addr supplies the ServerName.
		mc.TLSConfig = "true"
	default:
		return nil, fmt.Errorf("mysqldriver: unknown TLSMode %v", cfg.TLSMode)
	}

	return mc, nil
}

func (d *mysqlDriver) Open(_ context.Context, _ MyConfig) (Pool, error) {
	return &mysqlPool{db: d.db, tlsName: d.tlsName}, nil
}

func (d *mysqlDriver) Tag() string { return "go-sql-driver/mysql" }

type mysqlPool struct {
	db      *sql.DB
	tlsName string
}

func (p *mysqlPool) Acquire(ctx context.Context) (Conn, error) {
	c, err := p.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	var id uint64
	if err := c.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("mysqldriver: read CONNECTION_ID: %w", err)
	}
	return &mysqlConn{conn: c, id: id}, nil
}

func (p *mysqlPool) Stat() PoolStat {
	s := p.db.Stats()
	return PoolStat{
		AcquiredConns: int32(s.InUse),
		MaxConns:      int32(s.MaxOpenConnections),
		IdleConns:     int32(s.Idle),
		TotalConns:    int32(s.OpenConnections),
	}
}

func (p *mysqlPool) Close(_ context.Context) error {
	err := p.db.Close()
	if p.tlsName != "" {
		gomysql.DeregisterTLSConfig(p.tlsName)
	}
	return err
}

type mysqlConn struct {
	conn *sql.Conn
	id   uint64
}

func (c *mysqlConn) ConnID() uint64 { return c.id }

type mysqlNativeError struct {
	number uint16
	err    error
}

func (e mysqlNativeError) MyErrorNumber() uint16 { return e.number }
func (e mysqlNativeError) Error() string         { return e.err.Error() }
func (e mysqlNativeError) Unwrap() error         { return e.err }

// Without this shim every server error would reach ErrMap without its native number.
func translateDriverError(err error) error {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		return mysqlNativeError{number: me.Number, err: err}
	}
	return err
}

func (c *mysqlConn) ExecContext(ctx context.Context, query string, args ...any) (int64, error) {
	res, err := c.conn.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, translateDriverError(err)
	}
	return res.RowsAffected()
}

func (c *mysqlConn) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	rows, err := c.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, translateDriverError(err)
	}
	return &mysqlRows{rows: rows}, nil
}

func (c *mysqlConn) PrepareContext(ctx context.Context, query string) error {
	stmt, err := c.conn.PrepareContext(ctx, query)
	if err != nil {
		return translateDriverError(err)
	}
	return stmt.Close()
}

func (c *mysqlConn) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	tx, err := c.conn.BeginTx(ctx, &sql.TxOptions{
		Isolation: translateIsolationToStdlib(opts.Isolation),
		ReadOnly:  opts.ReadOnly,
	})
	if err != nil {
		return nil, translateDriverError(err)
	}
	return &mysqlTx{tx: tx}, nil
}

func (c *mysqlConn) Close() error { return c.conn.Close() }

func translateIsolationToStdlib(l IsolationLevel) sql.IsolationLevel {
	switch l {
	case IsoReadUncommitted:
		return sql.LevelReadUncommitted
	case IsoReadCommitted:
		return sql.LevelReadCommitted
	case IsoRepeatableRead:
		return sql.LevelRepeatableRead
	case IsoSerializable:
		return sql.LevelSerializable
	default:
		return sql.LevelDefault
	}
}

type mysqlRows struct {
	rows *sql.Rows
}

func (r *mysqlRows) Next() bool                 { return r.rows.Next() }
func (r *mysqlRows) Scan(dest ...any) error     { return r.rows.Scan(dest...) }
func (r *mysqlRows) Columns() ([]string, error) { return r.rows.Columns() }
func (r *mysqlRows) Err() error                 { return r.rows.Err() }
func (r *mysqlRows) Close() error               { return r.rows.Close() }

type mysqlTx struct {
	tx *sql.Tx
}

func (t *mysqlTx) ExecContext(ctx context.Context, query string, args ...any) (int64, error) {
	res, err := t.tx.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, translateDriverError(err)
	}
	return res.RowsAffected()
}

func (t *mysqlTx) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	rows, err := t.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, translateDriverError(err)
	}
	return &mysqlRows{rows: rows}, nil
}

func (t *mysqlTx) Commit() error   { return t.tx.Commit() }
func (t *mysqlTx) Rollback() error { return t.tx.Rollback() }
