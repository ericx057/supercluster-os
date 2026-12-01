//go:build integration

package postgres

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

var _ Driver = (*pgxDriver)(nil)

type pgxDriver struct {
	pool    *pgxpool.Pool
	connSeq atomic.Uint64
}

func NewPgxDriver(ctx context.Context, cfg PgConfig) (Driver, error) {
	connStr := buildConnString(cfg)

	poolCfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("pgxdriver: parse config: %w", err)
	}
	if cfg.Password != "" {
		poolCfg.ConnConfig.Password = cfg.Password
	}

	// pgx resolves the host and dials each address separately, so every candidate passes the guard.
	if cfg.DialFunc != nil {
		poolCfg.ConnConfig.DialFunc = cfg.DialFunc
	}

	poolCfg.MaxConns = int32(cfg.PoolSize)
	poolCfg.MaxConnLifetime = cfg.MaxLifetime
	poolCfg.MaxConnIdleTime = cfg.IdleTimeout

	if cfg.PinnedServerCertSHA256 != "" {
		pin := cfg.PinnedServerCertSHA256

		if poolCfg.ConnConfig.TLSConfig == nil {
			poolCfg.ConnConfig.TLSConfig = &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: true, //nolint:gosec // leaf-hash verified below
			}
		}
		baseTLS := poolCfg.ConnConfig.TLSConfig
		minVer := baseTLS.MinVersion
		if minVer == 0 {
			minVer = tls.VersionTLS12
		}
		poolCfg.ConnConfig.TLSConfig = &tls.Config{
			MinVersion:         minVer,
			InsecureSkipVerify: baseTLS.InsecureSkipVerify, //nolint:gosec
			ServerName:         baseTLS.ServerName,
			RootCAs:            baseTLS.RootCAs,
			VerifyConnection: func(cs tls.ConnectionState) error {
				if len(cs.PeerCertificates) == 0 {
					return fmt.Errorf("pgxdriver: no server cert presented for pinning")
				}
				return VerifyPinnedCert(cs.PeerCertificates[0].Raw, pin)
			},
		}
	}

	// Session-wide default; individual statements may still SET LOCAL a tighter one.
	if cfg.StatementTimeout > 0 {
		ms := cfg.StatementTimeout.Milliseconds()
		poolCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, fmt.Sprintf("SET statement_timeout = '%dms'", ms))
			return err
		}
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("pgxdriver: create pool: %w", err)
	}

	return &pgxDriver{pool: pool}, nil
}

func buildConnString(cfg PgConfig) string {
	s := fmt.Sprintf("host=%s port=%d user=%s dbname=%s",
		quoteLibpqValue(cfg.Host), cfg.Port, quoteLibpqValue(cfg.User), quoteLibpqValue(cfg.Database))
	if cfg.TLSMode != TLSModeUnspecified {
		s += " sslmode=" + cfg.TLSMode.String()
	}
	return s
}

func quoteLibpqValue(v string) string {
	var b []byte
	b = append(b, '\'')
	for i := 0; i < len(v); i++ {
		if v[i] == '\'' || v[i] == '\\' {
			b = append(b, '\\')
		}
		b = append(b, v[i])
	}
	b = append(b, '\'')
	return string(b)
}

func (d *pgxDriver) Acquire(ctx context.Context) (Conn, error) {
	pc, err := d.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	seq := d.connSeq.Add(1)
	pid := pc.Conn().PgConn().PID()
	id := fmt.Sprintf("pg-conn-%d-%d", pid, seq)
	return &pgxConn{conn: pc, id: id}, nil
}

func (d *pgxDriver) Close() error {
	d.pool.Close()
	return nil
}

func (d *pgxDriver) Stat() PoolStat {
	s := d.pool.Stat()
	return PoolStat{
		AcquiredConns: s.AcquiredConns(),
		MaxConns:      s.MaxConns(),
		IdleConns:     s.IdleConns(),
		TotalConns:    s.TotalConns(),
	}
}

func (d *pgxDriver) Cancel(ctx context.Context, pid uint32) error {
	conn, err := d.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	_, err = conn.Exec(ctx, "SELECT pg_cancel_backend($1)", pid)
	return err
}

type pgxConn struct {
	conn *pgxpool.Conn
	id   string
}

var _ Conn = (*pgxConn)(nil)

func (c *pgxConn) ID() string { return c.id }

func (c *pgxConn) PID() uint32 {
	return c.conn.Conn().PgConn().PID()
}

func (c *pgxConn) Release() {
	c.conn.Release()
}

func (c *pgxConn) Exec(ctx context.Context, sql string, args []any) (int64, error) {
	tag, err := c.conn.Exec(ctx, sql, positionalArgs(args)...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (c *pgxConn) Query(ctx context.Context, sql string, args []any) (Rows, error) {
	rows, err := c.conn.Query(ctx, sql, positionalArgs(args)...)
	if err != nil {
		return nil, err
	}
	return &pgxRows{rows: rows}, nil
}

// Isolation and read-only are applied by relDriver.BeginTx via SET TRANSACTION.
func (c *pgxConn) BeginTx(ctx context.Context, _ base.TxnOptions) (Tx, error) {
	tx, err := c.conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &pgxTxWrapper{tx: tx}, nil
}

func (c *pgxConn) Prepare(ctx context.Context, name, sql string) error {
	_, err := c.conn.Conn().Prepare(ctx, name, sql)
	return err
}

type pgxRows struct {
	rows pgx.Rows
}

var _ Rows = (*pgxRows)(nil)

func (r *pgxRows) Next() bool { return r.rows.Next() }

func (r *pgxRows) Scan(dest ...any) error { return r.rows.Scan(dest...) }

func (r *pgxRows) Values() ([]any, error) { return r.rows.Values() }

func (r *pgxRows) Err() error { return r.rows.Err() }

func (r *pgxRows) Close() error {
	r.rows.Close()
	return r.rows.Err()
}

func (r *pgxRows) FieldDescriptions() []FieldDescription {
	fields := r.rows.FieldDescriptions()
	out := make([]FieldDescription, len(fields))
	for i, f := range fields {
		out[i] = FieldDescription{
			Name:     string(f.Name),
			TypeOID:  uint32(f.DataTypeOID),
			TypeName: pgOIDName(f.DataTypeOID),
		}
	}
	return out
}

type pgxTxWrapper struct {
	tx pgx.Tx
}

var _ Tx = (*pgxTxWrapper)(nil)

func (t *pgxTxWrapper) Commit(ctx context.Context) error { return t.tx.Commit(ctx) }

func (t *pgxTxWrapper) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func (t *pgxTxWrapper) Exec(ctx context.Context, sql string, args []any) (int64, error) {
	tag, err := t.tx.Exec(ctx, sql, positionalArgs(args)...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (t *pgxTxWrapper) Query(ctx context.Context, sql string, args []any) (Rows, error) {
	rows, err := t.tx.Query(ctx, sql, positionalArgs(args)...)
	if err != nil {
		return nil, err
	}
	return &pgxRows{rows: rows}, nil
}

func positionalArgs(args []any) []any {
	if args == nil {
		return nil
	}
	return args
}

func pgOIDName(oid uint32) string {
	names := map[uint32]string{
		16:   "bool",
		17:   "bytea",
		20:   "int8",
		21:   "int2",
		23:   "int4",
		25:   "text",
		700:  "float4",
		701:  "float8",
		790:  "money",
		1043: "varchar",
		1082: "date",
		1114: "timestamp",
		1184: "timestamptz",
		1700: "numeric",
		2950: "uuid",
	}
	if n, ok := names[oid]; ok {
		return n
	}
	return fmt.Sprintf("oid(%d)", oid)
}

var _ = (*pgconn.PgError)(nil)
