package dynamodb

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func (a *DynamoDBAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	dc, ok := conn.(*dynamoConnection)
	if !ok {
		return core.Schema{}, core.New(core.INVALID_QUERY, "dynamodb_introspect_foreign_connection")
	}
	if dc.closed.Load() {
		return core.Schema{}, core.New(core.SOURCE_UNAVAILABLE, "dynamodb_introspect_connection_closed")
	}

	// One admission slot covers the whole batch.
	if err := a.admission.Acquire(ctx); err != nil {
		return core.Schema{}, err
	}
	defer a.admission.Release()

	a.mu.Lock()
	tables := append([]string(nil), a.cfg.Tables...)
	a.mu.Unlock()

	sch := core.Schema{
		TenantID:       dc.tenant,
		SourceID:       dc.source,
		AdapterID:      a.ID(),
		AdapterVersion: a.version,
		RefreshedAt:    time.Now().UTC(),
	}

	var firstErr error
	successCount := 0
	for _, name := range tables {
		armedCtx, releaseTimer := a.cancel.Arm(ctx)
		td, err := dc.client.DescribeTable(armedCtx, DescribeTableInput{TableName: name})
		releaseTimer()
		if err != nil {
			if a.poison.Observe(err) {
				a.markClientPoisoned()
			}
			if firstErr == nil {
				firstErr = a.errs.Wrap(err)
			}
			continue
		}
		a.poison.Reset()
		desc := td.Table
		if !isUsableTableStatus(desc.TableStatus) {
			// Skipped, not failed: consumers must not route queries to a vanishing table.
			continue
		}
		sch.Objects = append(sch.Objects, schemaObjectForTable(desc))
		successCount++

		for _, gsi := range desc.GlobalSecondaryIndexes {
			sch.Objects = append(sch.Objects, schemaObjectForGSI(desc.TableName, gsi))
		}
		// LSIs have no throughput of their own.
		for _, lsi := range desc.LocalSecondaryIndexes {
			sch.Objects = append(sch.Objects, schemaObjectForLSI(desc.TableName, lsi))
		}
	}

	// Partial success is success; only an all-tables failure is returned.
	if successCount == 0 && firstErr != nil {
		return core.Schema{}, firstErr
	}
	return sch, nil
}

// UPDATING tables still serve reads.
func isUsableTableStatus(s string) bool {
	switch s {
	case "ACTIVE", "UPDATING":
		return true
	}
	return false
}

func schemaObjectForTable(td TableDescription) core.SchemaObject {
	cols := make([]core.SchemaColumn, 0, len(td.AttributeDefinitions))
	for _, a := range td.AttributeDefinitions {
		cols = append(cols, core.SchemaColumn{
			Name:     a.AttributeName,
			DataType: a.AttributeType,
			// DescribeTable lists only key attributes, which are never null.
			Nullable: false,
		})
	}
	return core.SchemaObject{
		Name:    td.TableName,
		Kind:    "table",
		Columns: cols,
	}
}

func schemaObjectForGSI(tableName string, gsi GSIDescription) core.SchemaObject {
	cols := make([]core.SchemaColumn, 0, len(gsi.KeySchema))
	for _, k := range gsi.KeySchema {
		cols = append(cols, core.SchemaColumn{
			Name:     k.AttributeName,
			DataType: keyTypeAsDataType(k.KeyType),
			Nullable: false,
		})
	}
	return core.SchemaObject{
		Name:    tableName + "." + gsi.IndexName,
		Kind:    "gsi",
		Columns: cols,
	}
}

func schemaObjectForLSI(tableName string, lsi LSIDescription) core.SchemaObject {
	cols := make([]core.SchemaColumn, 0, len(lsi.KeySchema))
	for _, k := range lsi.KeySchema {
		cols = append(cols, core.SchemaColumn{
			Name:     k.AttributeName,
			DataType: keyTypeAsDataType(k.KeyType),
			Nullable: false,
		})
	}
	return core.SchemaObject{
		Name:    tableName + "." + lsi.IndexName,
		Kind:    "lsi",
		Columns: cols,
	}
}

func keyTypeAsDataType(keyType string) string {
	return keyType
}
