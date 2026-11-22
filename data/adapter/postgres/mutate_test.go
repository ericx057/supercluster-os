package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestPostgres_Mutate_InsertEmitsBoundSQL(t *testing.T) {
	t.Parallel()

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	a, drv := makeAdapterWithScriptable(t, cfg)
	pc := connectAndGet(t, a)

	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "users",
		Record: map[string]core.FilterValue{
			"id":    core.NewInt64FilterValue(7),
			"email": core.NewStringFilterValue("a@b.com"),
		},
	}

	res, err := a.Mutate(context.Background(), pc, m)
	if err != nil {
		t.Fatalf("Mutate: unexpected error: %v", err)
	}
	if res.AdapterID != "postgres" {
		t.Errorf("AdapterID: got %q, want %q", res.AdapterID, "postgres")
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}

	foundInsert := false
	for _, sql := range sc.execSQLs {
		if strings.Contains(sql, "INSERT INTO") {
			foundInsert = true

			if strings.Contains(sql, "'") {
				t.Errorf("INSERT SQL contains single-quoted literal: %q", sql)
			}
			if !strings.Contains(sql, "$1") {
				t.Errorf("INSERT SQL missing $1 placeholder: %q", sql)
			}
		}
	}
	if !foundInsert {
		t.Errorf("expected an INSERT SQL in exec calls; got: %v", sc.execSQLs)
	}
}

func TestPostgres_Mutate_UpdateRequiresConditions(t *testing.T) {
	t.Parallel()

	cfg := PgConfig{Host: "localhost", Port: 5432, Database: "db"}
	a, _ := makeAdapterWithScriptable(t, cfg)
	pc := connectAndGet(t, a)

	m := core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "users",
		Record: map[string]core.FilterValue{
			"email": core.NewStringFilterValue("new@b.com"),
		},
	}

	_, err := a.Mutate(context.Background(), pc, m)
	if err == nil {
		t.Fatal("Mutate: expected INVALID_QUERY for update without conditions, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Mutate: code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestPostgres_Mutate_DeleteEmitsBoundSQL(t *testing.T) {
	t.Parallel()

	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	a, drv := makeAdapterWithScriptable(t, cfg)
	pc := connectAndGet(t, a)

	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "users",
		Conditions: core.FilterDoc{
			Root: eqNode("id", core.NewInt64FilterValue(7)),
		},
	}

	_, err := a.Mutate(context.Background(), pc, m)
	if err != nil {
		t.Fatalf("Mutate: unexpected error: %v", err)
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}

	foundDelete := false
	for _, sql := range sc.execSQLs {
		if strings.Contains(sql, "DELETE FROM") {
			foundDelete = true

			if strings.Contains(sql, "'") {
				t.Errorf("DELETE SQL contains single-quoted literal: %q", sql)
			}
			if !strings.Contains(sql, "$1") {
				t.Errorf("DELETE SQL missing $1 placeholder: %q", sql)
			}
		}
	}
	if !foundDelete {
		t.Errorf("expected a DELETE SQL; got: %v", sc.execSQLs)
	}
}

func TestPostgres_Mutate_ReadOnlyRejectsWrites(t *testing.T) {
	t.Parallel()

	cfg := PgConfig{
		Host:     "localhost",
		Port:     5432,
		Database: "db",
		ReadOnly: true,
	}
	a, _ := makeAdapterWithScriptable(t, cfg)
	pc := connectAndGet(t, a)

	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "users",
		Record: map[string]core.FilterValue{
			"id": core.NewInt64FilterValue(1),
		},
	}

	_, err := a.Mutate(context.Background(), pc, m)
	if err == nil {
		t.Fatal("Mutate: expected INVALID_QUERY for read-only source, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Mutate: code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "read_only_source" {
		t.Errorf("Mutate: message = %q, want read_only_source", ce.Message)
	}
}
