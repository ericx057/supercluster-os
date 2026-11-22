package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type scriptedRows struct {
	rows    [][]any
	current int
	err     error
}

func (r *scriptedRows) Next() bool {
	if r.err != nil {
		return false
	}
	r.current++
	return r.current <= len(r.rows)
}

func (r *scriptedRows) Scan(dest ...any) error {
	if r.current < 1 || r.current > len(r.rows) {
		return errors.New("no current row")
	}
	row := r.rows[r.current-1]
	for i, d := range dest {
		if i >= len(row) {
			break
		}
		switch p := d.(type) {
		case *string:
			if s, ok := row[i].(string); ok {
				*p = s
			}
		}
	}
	return nil
}

func (r *scriptedRows) Values() ([]any, error)                { return nil, nil }
func (r *scriptedRows) Err() error                            { return r.err }
func (r *scriptedRows) Close() error                          { return nil }
func (r *scriptedRows) FieldDescriptions() []FieldDescription { return nil }

var _ Rows = (*scriptedRows)(nil)

type introspectConn struct {
	scriptableConn
	queryIdx   int
	objectRows Rows
	columnRows Rows
	forceErr   error
}

func (c *introspectConn) Query(_ context.Context, sql string, _ []any) (Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.querySQLs = append(c.querySQLs, sql)
	if c.forceErr != nil {
		return nil, c.forceErr
	}
	c.queryIdx++
	if c.queryIdx == 1 {
		return c.objectRows, nil
	}
	return c.columnRows, nil
}

func buildIntrospectAdapter(t *testing.T, cfg PgConfig, ic *introspectConn) (*PostgresAdapter, *pgConnection) {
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

	drv := &scriptableDriver{}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}

	pc := &pgConnection{
		id:         "introspect-conn",
		driverConn: ic,
		adapter:    a,
	}
	return a, pc
}

func TestPostgres_Introspect_PopulatesAllObjects(t *testing.T) {
	t.Parallel()

	objectRows := &scriptedRows{
		rows: [][]any{
			{"public", "users", "BASE TABLE"},
			{"public", "events", "BASE TABLE"},
			{"public", "v_summary", "VIEW"},
		},
	}
	columnRows := &scriptedRows{
		rows: [][]any{
			{"public", "users", "id", "integer", "NO"},
			{"public", "users", "email", "text", "YES"},
			{"public", "events", "id", "integer", "NO"},
			{"public", "v_summary", "count", "bigint", "YES"},
		},
	}

	ic := &introspectConn{
		objectRows: objectRows,
		columnRows: columnRows,
	}
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	a, pc := buildIntrospectAdapter(t, cfg, ic)

	schema, err := a.Introspect(context.Background(), pc)
	if err != nil {
		t.Fatalf("Introspect: unexpected error: %v", err)
	}

	if len(schema.Objects) != 3 {
		t.Errorf("Objects count: got %d, want 3", len(schema.Objects))
	}

	kindMap := make(map[string]string)
	for _, o := range schema.Objects {
		kindMap[o.Name] = o.Kind
	}
	if k := kindMap["users"]; k != "table" {
		t.Errorf("users kind: got %q, want %q", k, "table")
	}
	if k := kindMap["events"]; k != "table" {
		t.Errorf("events kind: got %q, want %q", k, "table")
	}
	if k := kindMap["v_summary"]; k != "view" {
		t.Errorf("v_summary kind: got %q, want %q", k, "view")
	}

	colMap := make(map[string][]core.SchemaColumn)
	for _, o := range schema.Objects {
		colMap[o.Name] = o.Columns
	}
	if len(colMap["users"]) != 2 {
		t.Errorf("users columns: got %d, want 2", len(colMap["users"]))
	}
	if len(colMap["events"]) != 1 {
		t.Errorf("events columns: got %d, want 1", len(colMap["events"]))
	}
	if len(colMap["v_summary"]) != 1 {
		t.Errorf("v_summary columns: got %d, want 1", len(colMap["v_summary"]))
	}

	for _, col := range colMap["users"] {
		switch col.Name {
		case "id":
			if col.Nullable {
				t.Errorf("users.id should not be nullable")
			}
		case "email":
			if !col.Nullable {
				t.Errorf("users.email should be nullable")
			}
		}
	}
}

func TestPostgres_Introspect_PropagatesDialectError(t *testing.T) {
	t.Parallel()

	dialectErr := errors.New("mock dialect failure")
	ic := &introspectConn{
		forceErr: dialectErr,
	}
	cfg := PgConfig{Host: "localhost", Port: 5432, Database: "db"}
	a, pc := buildIntrospectAdapter(t, cfg, ic)

	_, err := a.Introspect(context.Background(), pc)
	if err == nil {
		t.Fatal("Introspect: expected error from dialect, got nil")
	}
}
