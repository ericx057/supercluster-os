package postgres

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type pgIntrospectDialect struct {
	conn *pgConnection
}

func (d *pgIntrospectDialect) ListObjects(ctx context.Context, _ core.Connection) ([]base.RawObject, error) {
	const sql = `SELECT table_schema, table_name, table_type ` +
		`FROM information_schema.tables ` +
		`WHERE table_schema NOT IN ('pg_catalog','information_schema') ` +
		`ORDER BY table_schema, table_name`

	rows, err := d.conn.driverConn.Query(ctx, sql, nil)
	if err != nil {
		return nil, fmt.Errorf("introspect list_objects: %w", err)
	}
	defer rows.Close()

	var objects []base.RawObject
	for rows.Next() {
		var schema, name, tableType string
		if err := rows.Scan(&schema, &name, &tableType); err != nil {
			return nil, fmt.Errorf("introspect list_objects scan: %w", err)
		}
		kind := mapTableType(tableType)
		objects = append(objects, base.RawObject{
			Schema: schema,
			Name:   name,
			Kind:   kind,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("introspect list_objects rows: %w", err)
	}
	return objects, nil
}

func (d *pgIntrospectDialect) ListColumns(ctx context.Context, _ core.Connection) ([]base.RawColumn, error) {
	const sql = `SELECT table_schema, table_name, column_name, data_type, is_nullable ` +
		`FROM information_schema.columns ` +
		`WHERE table_schema NOT IN ('pg_catalog','information_schema') ` +
		`ORDER BY table_schema, table_name, ordinal_position`

	rows, err := d.conn.driverConn.Query(ctx, sql, nil)
	if err != nil {
		return nil, fmt.Errorf("introspect list_columns: %w", err)
	}
	defer rows.Close()

	var cols []base.RawColumn
	for rows.Next() {
		var schema, object, name, dataType, isNullable string
		if err := rows.Scan(&schema, &object, &name, &dataType, &isNullable); err != nil {
			return nil, fmt.Errorf("introspect list_columns scan: %w", err)
		}
		cols = append(cols, base.RawColumn{
			Schema:   schema,
			Object:   object,
			Name:     name,
			DataType: dataType,
			Nullable: isNullable == "YES",
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("introspect list_columns rows: %w", err)
	}
	return cols, nil
}

func mapTableType(tableType string) string {
	switch tableType {
	case "BASE TABLE":
		return "table"
	case "VIEW":
		return "view"
	default:
		return tableType
	}
}

func runPgIntrospect(ctx context.Context, pc *pgConnection, a *PostgresAdapter) (core.Schema, error) {
	dialect := &pgIntrospectDialect{conn: pc}
	return base.RunIntrospect(ctx, pc, dialect, base.IntrospectMeta{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
	})
}
