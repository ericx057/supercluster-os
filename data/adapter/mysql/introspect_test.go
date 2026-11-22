package mysql

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type scriptedRow []string

type scriptedIntrospectRows struct {
	rows    []scriptedRow
	current int
	err     error
	closed  bool
}

func (r *scriptedIntrospectRows) Next() bool {
	if r.err != nil {
		return false
	}
	if r.current >= len(r.rows) {
		return false
	}
	r.current++
	return true
}

func (r *scriptedIntrospectRows) Scan(dest ...any) error {
	if r.current < 1 || r.current > len(r.rows) {
		return errScriptedRowsExhausted
	}
	row := r.rows[r.current-1]
	for i, d := range dest {
		if i >= len(row) {
			break
		}
		switch p := d.(type) {
		case *string:
			*p = row[i]
		}
	}
	return nil
}

func (r *scriptedIntrospectRows) Columns() ([]string, error) { return nil, nil }
func (r *scriptedIntrospectRows) Err() error                 { return r.err }
func (r *scriptedIntrospectRows) Close() error {
	r.closed = true
	return nil
}

var errScriptedRowsExhausted = errIntrospectScripted("scripted_rows_exhausted")

type errIntrospectScripted string

func (e errIntrospectScripted) Error() string { return string(e) }

var _ Rows = (*scriptedIntrospectRows)(nil)

type introspectFakeConn struct {
	mu             sync.Mutex
	id             uint64
	recordedSQLs   []string
	tablesRows     []scriptedRow
	partitionsRows []scriptedRow
	routinesRows   []scriptedRow
	columnsRows    []scriptedRow
	errTables      error
	errPartitions  error
	errRoutines    error
	errColumns     error
}

func (c *introspectFakeConn) ConnID() uint64 { return c.id }

func (c *introspectFakeConn) ExecContext(_ context.Context, _ string, _ ...any) (int64, error) {
	return 0, nil
}

func (c *introspectFakeConn) QueryContext(_ context.Context, q string, _ ...any) (Rows, error) {
	c.mu.Lock()
	c.recordedSQLs = append(c.recordedSQLs, q)
	c.mu.Unlock()

	upper := strings.ToUpper(q)
	switch {
	case strings.Contains(upper, "INFORMATION_SCHEMA.TABLES"):
		if c.errTables != nil {
			return nil, c.errTables
		}
		return &scriptedIntrospectRows{rows: c.tablesRows}, nil
	case strings.Contains(upper, "INFORMATION_SCHEMA.PARTITIONS"):
		if c.errPartitions != nil {
			return nil, c.errPartitions
		}
		return &scriptedIntrospectRows{rows: c.partitionsRows}, nil
	case strings.Contains(upper, "INFORMATION_SCHEMA.ROUTINES"):
		if c.errRoutines != nil {
			return nil, c.errRoutines
		}
		return &scriptedIntrospectRows{rows: c.routinesRows}, nil
	case strings.Contains(upper, "INFORMATION_SCHEMA.COLUMNS"):
		if c.errColumns != nil {
			return nil, c.errColumns
		}
		return &scriptedIntrospectRows{rows: c.columnsRows}, nil
	}

	return &scriptedIntrospectRows{}, nil
}

func (c *introspectFakeConn) PrepareContext(_ context.Context, _ string) error { return nil }

func (c *introspectFakeConn) BeginTx(_ context.Context, _ TxOptions) (Tx, error) {
	return &fakeTx{}, nil
}

func (c *introspectFakeConn) Close() error { return nil }

func (c *introspectFakeConn) recordedQueries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.recordedSQLs))
	copy(out, c.recordedSQLs)
	return out
}

var _ Conn = (*introspectFakeConn)(nil)

func makeIntrospectAdapter(t *testing.T, ifc *introspectFakeConn) (*MySQLAdapter, *myConnection) {
	t.Helper()
	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	drv := &recordingDriver{
		pool: &recordingPool{conns: []*recordingConn{{id: ifc.id}}},
	}
	cfg := MyConfig{
		Host:     "localhost",
		Port:     3306,
		Database: "testdb",
	}
	a, err := NewMySQLAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "mysql",
		Options: map[string]string{
			"host":     "localhost",
			"port":     "3306",
			"database": "testdb",
		},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	mc, ok := conn.(*myConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *myConnection", conn)
	}
	mc.driverConn = ifc
	return a, mc
}

func TestMySQL_Introspect_RejectsForeignConnectionTypeWithInternalError(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	_, err := a.Introspect(context.Background(), &fakeForeignConn{})
	if err == nil {
		t.Fatal("Introspect with foreign conn: expected INTERNAL_ERROR, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Introspect: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Introspect: code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestMySQL_Introspect_PopulatesAllObjects(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 200,
		tablesRows: []scriptedRow{
			{"app", "users", "BASE TABLE"},
			{"app", "v_summary", "VIEW"},
		},
		partitionsRows: []scriptedRow{
			{"app", "events", "p2026_q1"},
		},
		routinesRows: []scriptedRow{
			{"app", "compute_total", "FUNCTION"},
		},
		columnsRows: []scriptedRow{},
	}
	a, mc := makeIntrospectAdapter(t, ifc)

	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: unexpected error: %v", err)
	}
	if got, want := len(schema.Objects), 4; got != want {
		t.Fatalf("Objects count: got %d, want %d (table+view+partition+routine)", got, want)
	}

	kinds := make(map[string]int)
	for _, o := range schema.Objects {
		kinds[o.Kind]++
	}
	wantKinds := map[string]int{
		"table":     1,
		"view":      1,
		"partition": 1,
		"routine":   1,
	}
	if !reflect.DeepEqual(kinds, wantKinds) {
		t.Errorf("Kinds tally: got %+v, want %+v", kinds, wantKinds)
	}
}

func TestMySQL_Introspect_TablesUseTableKind(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 201,
		tablesRows: []scriptedRow{
			{"app", "users", "BASE TABLE"},
			{"app", "events", "BASE TABLE"},
		},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	for _, o := range schema.Objects {
		if o.Kind != "table" {
			t.Errorf("object %q: kind = %q, want %q", o.Name, o.Kind, "table")
		}
	}
}

func TestMySQL_Introspect_ViewsUseViewKind(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 202,
		tablesRows: []scriptedRow{
			{"app", "v_users", "VIEW"},
			{"app", "v_orders", "VIEW"},
		},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	for _, o := range schema.Objects {
		if o.Kind != "view" {
			t.Errorf("object %q: kind = %q, want %q", o.Name, o.Kind, "view")
		}
	}
}

func TestMySQL_Introspect_PartitionsUsePartitionKind(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 203,
		partitionsRows: []scriptedRow{
			{"app", "events", "p2026_q1"},
			{"app", "events", "p2026_q2"},
		},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if got, want := len(schema.Objects), 2; got != want {
		t.Fatalf("Objects: got %d, want %d", got, want)
	}
	want := map[string]bool{
		"events:p2026_q1": true,
		"events:p2026_q2": true,
	}
	for _, o := range schema.Objects {
		if o.Kind != "partition" {
			t.Errorf("object %q: kind = %q, want %q", o.Name, o.Kind, "partition")
		}
		if !want[o.Name] {
			t.Errorf("object name = %q, want one of %v", o.Name, want)
		}
	}
}

func TestMySQL_Introspect_RoutinesUseRoutineKind(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 204,
		routinesRows: []scriptedRow{
			{"app", "compute_total", "FUNCTION"},
			{"app", "audit_insert", "PROCEDURE"},
		},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if got, want := len(schema.Objects), 2; got != want {
		t.Fatalf("Objects: got %d, want %d", got, want)
	}
	for _, o := range schema.Objects {
		if o.Kind != "routine" {
			t.Errorf("object %q: kind = %q, want %q (FUNCTION and PROCEDURE both informational only)", o.Name, o.Kind, "routine")
		}
	}
}

func TestMySQL_Introspect_RoutinesAreInformationalOnly(t *testing.T) {
	t.Parallel()
	caps := Capabilities()
	v := reflect.ValueOf(caps)
	tp := v.Type()
	forbidden := []string{"routine", "stored", "procedure", "function", "invoke", "callable"}
	for i := 0; i < tp.NumField(); i++ {
		fname := strings.ToLower(tp.Field(i).Name)
		for _, bad := range forbidden {
			if strings.Contains(fname, bad) {
				t.Errorf("core.Capabilities field %q hints routine-invocation; requires routines be information-only", tp.Field(i).Name)
			}
		}
	}

	if caps.SupportsSubscriptions {
		t.Error("Capabilities.SupportsSubscriptions = true; routines info-only does not enable Subscribe")
	}
	if caps.SupportsSchemaWrite {
		t.Error("Capabilities.SupportsSchemaWrite = true; routines info-only does not enable schema writes")
	}
}

func TestMySQL_Introspect_FiltersSystemSchemas(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{id: 205}
	a, mc := makeIntrospectAdapter(t, ifc)
	if _, err := a.Introspect(context.Background(), mc); err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	queries := ifc.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no QueryContext calls recorded")
	}

	systemSchemaList := "'mysql','information_schema','performance_schema','sys'"
	for i, q := range queries {
		if !strings.Contains(q, systemSchemaList) {
			t.Errorf("query[%d] missing system-schema filter %q; got: %q", i, systemSchemaList, q)
		}
	}
}

func TestMySQL_Introspect_AttachesColumnsToObjects(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 206,
		tablesRows: []scriptedRow{
			{"app", "users", "BASE TABLE"},
		},
		columnsRows: []scriptedRow{
			{"app", "users", "id", "int", "NO"},
			{"app", "users", "email", "varchar", "YES"},
		},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if got, want := len(schema.Objects), 1; got != want {
		t.Fatalf("Objects: got %d, want %d", got, want)
	}
	users := schema.Objects[0]
	if got, want := len(users.Columns), 2; got != want {
		t.Fatalf("users columns: got %d, want %d", got, want)
	}
	colByName := make(map[string]core.SchemaColumn)
	for _, c := range users.Columns {
		colByName[c.Name] = c
	}
	if id, ok := colByName["id"]; !ok || id.DataType != "int" || id.Nullable {
		t.Errorf("users.id: got %+v, want {Name:id DataType:int Nullable:false}", id)
	}
	if email, ok := colByName["email"]; !ok || email.DataType != "varchar" || !email.Nullable {
		t.Errorf("users.email: got %+v, want {Name:email DataType:varchar Nullable:true}", email)
	}
}

func TestMySQL_Introspect_DropsOrphanColumns(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id: 207,
		tablesRows: []scriptedRow{
			{"app", "users", "BASE TABLE"},
		},
		columnsRows: []scriptedRow{
			{"app", "users", "id", "int", "NO"},

			{"app", "ghost_table", "phantom", "text", "YES"},
		},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if got, want := len(schema.Objects), 1; got != want {
		t.Fatalf("Objects: got %d, want %d (orphan must not synthesise an object)", got, want)
	}
	if got, want := len(schema.Objects[0].Columns), 1; got != want {
		t.Fatalf("users columns: got %d, want %d (orphan must be dropped)", got, want)
	}
	if schema.Objects[0].Columns[0].Name != "id" {
		t.Errorf("kept column = %q, want %q", schema.Objects[0].Columns[0].Name, "id")
	}
}

func TestMySQL_Introspect_PropagatesListObjectsErrorViaErrMap(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id:        208,
		errTables: &fakeNativeMyError{num: 1146},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	_, err := a.Introspect(context.Background(), mc)
	if err == nil {
		t.Fatal("Introspect: expected list_objects driver error to surface, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Introspect: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Introspect: code = %v, want INTERNAL_ERROR (family-base RunIntrospect wrapping)", ce.Code)
	}
}

func TestMySQL_Introspect_PropagatesListColumnsErrorViaErrMap(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{
		id:         209,
		errColumns: &fakeNativeMyError{num: 1146},
	}
	a, mc := makeIntrospectAdapter(t, ifc)
	_, err := a.Introspect(context.Background(), mc)
	if err == nil {
		t.Fatal("Introspect: expected list_columns driver error to surface, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Introspect: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Introspect: code = %v, want INTERNAL_ERROR (family-base RunIntrospect wrapping)", ce.Code)
	}
}

func TestMySQL_Introspect_PreservesAdapterMetaInSchema(t *testing.T) {
	t.Parallel()
	ifc := &introspectFakeConn{id: 210}
	a, mc := makeIntrospectAdapter(t, ifc)
	schema, err := a.Introspect(context.Background(), mc)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if schema.AdapterID != core.AdapterID("mysql") {
		t.Errorf("AdapterID = %q, want %q", schema.AdapterID, "mysql")
	}
	if schema.AdapterVersion == "" {
		t.Error("AdapterVersion: empty string")
	}
}

var _ = base.IsoDefault
