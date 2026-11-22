package postgres

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const streamPolicyDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: pg_stream
        reason: blocked
    sources:
      pg_stream:
        operations:
          - verb: read
            tables: [users]
`

const streamPolicyRowFilterYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_stream:
        operations:
          - verb: read
            tables: [users]
            row_filter: "row['tenant_id'] == 'acme'"
`

const streamPolicyRedactYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_stream:
        operations:
          - verb: read
            tables: [users]
            columns:
              exclude: [ssn]
`

func streamCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

func streamBuildService(t *testing.T, yaml string) *policy.Service {
	t.Helper()
	return pgBuildService(t, yaml)
}

type declareSpy struct {
	mu           sync.Mutex
	declares     []string
	execSQLsAll  []string
	querySQLsAll []string
}

func (s *declareSpy) record(sql string, isExec bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if isExec {
		s.execSQLsAll = append(s.execSQLsAll, sql)
		if strings.Contains(sql, "DECLARE") {
			s.declares = append(s.declares, sql)
		}
	} else {
		s.querySQLsAll = append(s.querySQLsAll, sql)
	}
}

func (s *declareSpy) declareCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.declares)
}

func (s *declareSpy) lastDeclareSQL() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.declares) == 0 {
		return ""
	}
	return s.declares[len(s.declares)-1]
}

type spyConn struct {
	spy *declareSpy
}

func (c *spyConn) ID() string  { return "spy-conn" }
func (c *spyConn) PID() uint32 { return 0 }
func (c *spyConn) Release()    {}

func (c *spyConn) Exec(_ context.Context, sql string, _ []any) (int64, error) {
	c.spy.record(sql, true)
	return 1, nil
}

func (c *spyConn) Query(_ context.Context, sql string, _ []any) (Rows, error) {
	c.spy.record(sql, false)
	return &fakeRows{}, nil
}

func (c *spyConn) BeginTx(_ context.Context, _ base.TxnOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *spyConn) Prepare(_ context.Context, _, _ string) error { return nil }

var _ Conn = (*spyConn)(nil)

func makeStreamAdapterWithGate(t *testing.T, svc *policy.Service, caller policy.Caller) (*PostgresAdapter, *declareSpy) {
	t.Helper()
	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	drv := &scriptableDriver{}
	a, err := NewPostgresAdapter(b, drv, cfg,
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("pg_stream"),
	)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	spy := &declareSpy{}
	return a, spy
}

func getStreamPgConn(t *testing.T, a *PostgresAdapter, spy *declareSpy) *pgConnection {
	t.Helper()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "acme",
		SourceID:  "pg_stream",
		AdapterID: "postgres",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	pc, ok := conn.(*pgConnection)
	if !ok {
		t.Fatalf("Connect returned %T, want *pgConnection", conn)
	}
	pc.driverConn = &spyConn{spy: spy}
	return pc
}

func TestStream_GateDeny_NoDBIO(t *testing.T) {
	t.Parallel()

	svc := streamBuildService(t, streamPolicyDenyYAML)
	a, spy := makeStreamAdapterWithGate(t, svc, streamCaller())
	pc := getStreamPgConn(t, a, spy)

	_, err := a.Stream(context.Background(), pc, core.Query{Target: "users"})
	if err == nil {
		t.Fatal("expected deny error, got nil")
	}

	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}

	if spy.declareCount() != 0 {
		t.Fatalf("deny must not touch the driver; declares=%d", spy.declareCount())
	}
}

func TestStream_GateAllow_RowFilterInjected(t *testing.T) {
	t.Parallel()

	svc := streamBuildService(t, streamPolicyRowFilterYAML)
	a, spy := makeStreamAdapterWithGate(t, svc, streamCaller())
	pc := getStreamPgConn(t, a, spy)

	stream, err := a.Stream(context.Background(), pc, core.Query{Target: "users"})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	declareSQL := spy.lastDeclareSQL()
	if !strings.Contains(declareSQL, `"tenant_id" = $1`) {
		t.Fatalf("row_filter not merged into DECLARE SQL: %q", declareSQL)
	}
	if strings.Contains(declareSQL, "acme") {
		t.Fatalf("DECLARE SQL = %q, filter value must not be inlined", declareSQL)
	}

	if !strings.Contains(declareSQL, "CURSOR WITH HOLD FOR") {
		t.Fatalf("DECLARE must use WITH HOLD (autocommit consumers): %q", declareSQL)
	}
}

func TestStream_GateRedact_DropsColumn(t *testing.T) {
	t.Parallel()
	for name, proj := range map[string][]string{"projected": {"id", "ssn"}, "select_all": nil} {
		t.Run(name, func(t *testing.T) {
			svc := streamBuildService(t, streamPolicyRedactYAML)
			a, _ := makeStreamAdapterWithGate(t, svc, streamCaller())
			csConn := newCursorScriptableConn()
			rc := &rowReaderConn{cursorScriptableConn: csConn, rows: &fakeRowsWithFields{
				fields: []FieldDescription{{Name: "id"}, {Name: "ssn"}, {Name: "SSN"}},
				values: []any{int64(7), "123", "456"},
			}}
			pc := getStreamPgConn(t, a, &declareSpy{})
			pc.driverConn = rc

			stream, err := a.Stream(context.Background(), pc, core.Query{Target: "users", Projection: proj})
			if err != nil {
				t.Fatalf("Stream: %v", err)
			}
			defer stream.Close()
			rr := stream.(core.RowReader)
			n := 0
			for stream.Next(context.Background()) {
				n++
				if cols := rr.Columns(); len(cols) != 1 || cols[0] != "id" {
					t.Fatalf("columns = %v, want [id]", cols)
				}
			}
			if stream.Err() != nil || n != 1 {
				t.Fatalf("rows = %d err = %v", n, stream.Err())
			}
			for _, s := range csConn.execSQLsAll {
				if strings.Contains(s, "DECLARE") && strings.Contains(strings.ToLower(s), "ssn") {
					t.Fatalf("DECLARE selects the excluded column: %q", s)
				}
			}
		})
	}
}

func TestStream_GateRedact_PlaneStripsPassThrough(t *testing.T) {
	t.Parallel()
	yaml := strings.Replace(streamPolicyRedactYAML, "[ssn]", "[ssn, tenant_id]", 1)
	a, _ := makeStreamAdapterWithGate(t, streamBuildService(t, yaml), streamCaller())
	csConn := newCursorScriptableConn()
	rc := &rowReaderConn{cursorScriptableConn: csConn, rows: &fakeRowsWithFields{
		fields: []FieldDescription{{Name: "id"}, {Name: "ssn"}, {Name: "tenant_id"}},
		values: []any{int64(7), "123", "acme"},
	}}
	pc := getStreamPgConn(t, a, &declareSpy{})
	pc.driverConn = rc
	ctx := policy.WithAuthorizedRead(context.Background(), streamCaller(),
		policy.Operation{Verb: policy.VerbRead, Source: "pg_stream", Table: "users"}, "tenant_id")
	stream, err := a.Stream(ctx, pc, core.Query{Target: "users", Projection: []string{"id", "tenant_id"}})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()
	if !stream.Next(ctx) {
		t.Fatalf("no row: %v", stream.Err())
	}
	if cols := stream.(core.RowReader).Columns(); len(cols) != 2 || cols[0] != "id" || cols[1] != "tenant_id" {
		t.Fatalf("columns = %v, want [id tenant_id]", cols)
	}
}

func TestStream_NilGate_PreservesLegacyBehaviour(t *testing.T) {
	t.Parallel()

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}

	spy := &declareSpy{}
	drv := &scriptableDriver{
		connFactory: func() *scriptableConn { return &scriptableConn{} },
	}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := connectAndGet(t, a)
	pc.driverConn = &spyConn{spy: spy}

	stream, err := a.Stream(context.Background(), pc, core.Query{Target: "users"})
	if err != nil {
		t.Fatalf("Stream (nil gate): unexpected error: %v", err)
	}
	if stream == nil {
		t.Fatal("Stream (nil gate): returned nil ResultStream")
	}
	defer stream.Close()

	if spy.declareCount() == 0 {
		t.Fatal("nil gate must allow Stream to proceed; no DECLARE found")
	}
}
