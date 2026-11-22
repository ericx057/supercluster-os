package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestConformance_PostgresAdapter(t *testing.T) {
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
		Endpoint:  "localhost:5432",
		AdapterID: "postgres",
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

	obs := &noopObserver{}
	sb := &noopSandbox{}

	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("conformanceFactory: NewBaseAdapter: %v", err)
	}

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "conformancedb",
		StatementTimeout: 30_000_000_000,
		MaxInFlight:      1000,
	}

	a, err := NewPostgresAdapter(b, &conformanceDriver{}, cfg)
	if err != nil {
		t.Fatalf("conformanceFactory: NewPostgresAdapter: %v", err)
	}
	return a
}

type conformanceDriver struct{}

func (d *conformanceDriver) Acquire(_ context.Context) (Conn, error) {
	return &conformanceConn{}, nil
}

func (d *conformanceDriver) Close() error                             { return nil }
func (d *conformanceDriver) Stat() PoolStat                           { return PoolStat{MaxConns: 10} }
func (d *conformanceDriver) Cancel(_ context.Context, _ uint32) error { return nil }

var _ Driver = (*conformanceDriver)(nil)

type conformanceConn struct{}

func (c *conformanceConn) ID() string  { return "conformance-conn" }
func (c *conformanceConn) PID() uint32 { return 0 }
func (c *conformanceConn) Release()    {}

func (c *conformanceConn) Exec(_ context.Context, sql string, _ []any) (int64, error) {
	if err := conformanceSQLCheck(sql); err != nil {
		return 0, err
	}
	return 1, nil
}

func (c *conformanceConn) Query(_ context.Context, sql string, _ []any) (Rows, error) {
	if err := conformanceSQLCheck(sql); err != nil {
		return nil, err
	}
	return &fakeRows{}, nil
}

func (c *conformanceConn) BeginTx(_ context.Context, _ base.TxnOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *conformanceConn) Prepare(_ context.Context, _, _ string) error { return nil }

var _ Conn = (*conformanceConn)(nil)

func conformanceSQLCheck(sql string) error {
	if strings.Contains(sql, `"missing"`) {
		return &fakePgError{state: "42P01"}
	}
	return nil
}
