package mysql

import (
	"context"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type myIntrospectDialect struct {
	conn *myConnection
}

const systemSchemas = `('mysql','information_schema','performance_schema','sys')`

const listTablesSQL = `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE ` +
	`FROM INFORMATION_SCHEMA.TABLES ` +
	`WHERE TABLE_SCHEMA NOT IN ` + systemSchemas + ` ` +
	`ORDER BY TABLE_SCHEMA, TABLE_NAME`

const listPartitionsSQL = `SELECT TABLE_SCHEMA, TABLE_NAME, PARTITION_NAME ` +
	`FROM INFORMATION_SCHEMA.PARTITIONS ` +
	`WHERE TABLE_SCHEMA NOT IN ` + systemSchemas + ` ` +
	`AND PARTITION_NAME IS NOT NULL ` +
	`ORDER BY TABLE_SCHEMA, TABLE_NAME, PARTITION_NAME`

const listRoutinesSQL = `SELECT ROUTINE_SCHEMA, ROUTINE_NAME, ROUTINE_TYPE ` +
	`FROM INFORMATION_SCHEMA.ROUTINES ` +
	`WHERE ROUTINE_SCHEMA NOT IN ` + systemSchemas + ` ` +
	`ORDER BY ROUTINE_SCHEMA, ROUTINE_NAME`

const listColumnsSQL = `SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE ` +
	`FROM INFORMATION_SCHEMA.COLUMNS ` +
	`WHERE TABLE_SCHEMA NOT IN ` + systemSchemas + ` ` +
	`ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`

func (d *myIntrospectDialect) ListObjects(ctx context.Context, _ core.Connection) ([]base.RawObject, error) {
	var out []base.RawObject

	tables, err := d.queryTables(ctx)
	if err != nil {
		return nil, fmt.Errorf("introspect list_objects tables: %w", err)
	}
	out = append(out, tables...)

	partitions, err := d.queryPartitions(ctx)
	if err != nil {
		return nil, fmt.Errorf("introspect list_objects partitions: %w", err)
	}
	out = append(out, partitions...)

	routines, err := d.queryRoutines(ctx)
	if err != nil {
		return nil, fmt.Errorf("introspect list_objects routines: %w", err)
	}
	out = append(out, routines...)

	return out, nil
}

func (d *myIntrospectDialect) queryTables(ctx context.Context) ([]base.RawObject, error) {
	rows, err := d.conn.driverConn.QueryContext(ctx, listTablesSQL)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []base.RawObject
	for rows.Next() {
		var schema, name, tableType string
		if err := rows.Scan(&schema, &name, &tableType); err != nil {
			return nil, err
		}
		out = append(out, base.RawObject{
			Schema: schema,
			Name:   name,
			Kind:   mapMyTableType(tableType),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *myIntrospectDialect) queryPartitions(ctx context.Context) ([]base.RawObject, error) {
	rows, err := d.conn.driverConn.QueryContext(ctx, listPartitionsSQL)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []base.RawObject
	for rows.Next() {
		var schema, table, partition string
		if err := rows.Scan(&schema, &table, &partition); err != nil {
			return nil, err
		}
		out = append(out, base.RawObject{
			Schema: schema,
			Name:   table + ":" + partition,
			Kind:   "partition",
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *myIntrospectDialect) queryRoutines(ctx context.Context) ([]base.RawObject, error) {
	rows, err := d.conn.driverConn.QueryContext(ctx, listRoutinesSQL)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []base.RawObject
	for rows.Next() {
		var schema, name, routineType string
		if err := rows.Scan(&schema, &name, &routineType); err != nil {
			return nil, err
		}
		out = append(out, base.RawObject{
			Schema: schema,
			Name:   name,
			Kind:   "routine",
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *myIntrospectDialect) ListColumns(ctx context.Context, _ core.Connection) ([]base.RawColumn, error) {
	rows, err := d.conn.driverConn.QueryContext(ctx, listColumnsSQL)
	if err != nil {
		return nil, fmt.Errorf("introspect list_columns: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []base.RawColumn
	for rows.Next() {
		var schema, object, name, dataType, isNullable string
		if err := rows.Scan(&schema, &object, &name, &dataType, &isNullable); err != nil {
			return nil, fmt.Errorf("introspect list_columns scan: %w", err)
		}
		out = append(out, base.RawColumn{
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
	return out, nil
}

func mapMyTableType(tableType string) string {
	switch tableType {
	case "BASE TABLE":
		return "table"
	case "VIEW":
		return "view"
	default:
		return tableType
	}
}

func runMyIntrospect(ctx context.Context, mc *myConnection, a *MySQLAdapter) (core.Schema, error) {
	dialect := &myIntrospectDialect{conn: mc}
	return base.RunIntrospect(ctx, mc, dialect, base.IntrospectMeta{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
	})
}

func acquireMyConn(conn core.Connection) (*myConnection, error) {
	mc, ok := conn.(*myConnection)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "wrong_connection_type")
	}
	if mc.isClosed() {
		return nil, myConnectionClosed
	}
	return mc, nil
}
