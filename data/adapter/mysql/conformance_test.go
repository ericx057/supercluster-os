package mysql

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestConformance_MySQLAdapter(t *testing.T) {
	conformance.Run(t, conformance.Suite{
		Factory:       conformanceFactory,
		Config:        conformanceConfig(),
		ValidQuery:    conformanceValidQuery(),
		ValidMutation: conformanceValidMutation(),
		InvalidQuery:  conformanceInvalidQuery(),

		SkipSubscriptions: false,
		SkipTransactions:  false,
		SkipStreaming:     false,
	})
}

func conformanceConfig() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "src1",
		Endpoint:  "localhost:3306",
		AdapterID: "mysql",
		Options: map[string]string{
			"host":     "localhost",
			"port":     "3306",
			"database": "conformancedb",
		},
	}
}

func conformanceValidQuery() core.Query {
	return core.Query{
		Source:    "src1",
		Operation: core.OperationSelect,
		Target:    "orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "email",
			Values: []core.FilterValue{
				core.NewStringFilterValue("alice@example.com"),
			},
		}},
	}
}

func conformanceInvalidQuery() core.Query {
	return core.Query{
		Source:    "src1",
		Operation: core.OperationSelect,
		Target:    "",
	}
}

func conformanceValidMutation() core.Mutation {
	return core.Mutation{
		Source:         "src1",
		Verb:           core.MutationVerbInsert,
		Target:         "orders",
		IdempotencyKey: "conformance-key-1",
		Record: map[string]core.FilterValue{
			"amount": core.NewInt64FilterValue(100),
		},
	}
}

func conformanceFactory(t *testing.T) core.Adapter {
	t.Helper()

	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("conformanceFactory: NewBaseAdapter: %v", err)
	}

	cfg := MyConfig{
		Host:             "localhost",
		Port:             3306,
		Database:         "conformancedb",
		StatementTimeout: 30 * time.Second,
		MaxInFlight:      1000,
	}

	a, err := NewMySQLAdapter(b, &conformanceDriver{}, cfg)
	if err != nil {
		t.Fatalf("conformanceFactory: NewMySQLAdapter: %v", err)
	}
	return a
}

type conformanceDriver struct{}

func (d *conformanceDriver) Open(_ context.Context, _ MyConfig) (Pool, error) {
	return &conformancePool{}, nil
}

func (d *conformanceDriver) Tag() string { return "go-sql-driver/mysql" }

var _ Driver = (*conformanceDriver)(nil)

type conformancePool struct {
	next uint64
}

func (p *conformancePool) Acquire(_ context.Context) (Conn, error) {
	p.next++
	return &conformanceConn{id: p.next}, nil
}

func (p *conformancePool) Stat() PoolStat {
	return PoolStat{MaxConns: 10}
}

func (p *conformancePool) Close(_ context.Context) error { return nil }

var _ Pool = (*conformancePool)(nil)

type conformanceConn struct {
	id uint64
}

func (c *conformanceConn) ConnID() uint64 { return c.id }

func (c *conformanceConn) ExecContext(_ context.Context, sql string, _ ...any) (int64, error) {
	if err := conformanceSQLCheck(sql); err != nil {
		return 0, err
	}
	return 1, nil
}

func (c *conformanceConn) QueryContext(_ context.Context, sql string, _ ...any) (Rows, error) {
	if err := conformanceSQLCheck(sql); err != nil {
		return nil, err
	}
	return &fakeRows{}, nil
}

func (c *conformanceConn) PrepareContext(_ context.Context, _ string) error { return nil }

func (c *conformanceConn) BeginTx(_ context.Context, _ TxOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *conformanceConn) Close() error { return nil }

var _ Conn = (*conformanceConn)(nil)

func conformanceSQLCheck(sql string) error {
	if strings.Contains(sql, "`missing`") {
		return &fakeMyError{num: 1146}
	}
	return nil
}
