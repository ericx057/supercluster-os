package base

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type RawObject struct {
	Schema string
	Name   string
	// Kind uses the dialect's vocabulary, e.g. "table", "view", "materialized_view", "partition".
	Kind string
}

type RawColumn struct {
	Schema string
	Object string
	Name   string
	// DataType is the adapter-native type name.
	DataType string
	Nullable bool
}

// IntrospectDialect implementations must return metadata only, never row values.
type IntrospectDialect interface {
	ListObjects(ctx context.Context, conn core.Connection) ([]RawObject, error)
	ListColumns(ctx context.Context, conn core.Connection) ([]RawColumn, error)
}

type IntrospectMeta struct {
	TenantID       string
	SourceID       string
	AdapterID      core.AdapterID
	AdapterVersion string
}

// RunIntrospect drops columns whose object was not listed (a mid-DDL race).
func RunIntrospect(ctx context.Context, conn core.Connection, dialect IntrospectDialect, meta IntrospectMeta) (core.Schema, error) {
	if dialect == nil {
		return core.Schema{}, core.New(core.INTERNAL_ERROR, "introspect_nil_dialect")
	}
	if err := ctx.Err(); err != nil {
		return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}

	rawObjects, err := dialect.ListObjects(ctx, conn)
	if err != nil {
		return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, err)
	}
	rawCols, err := dialect.ListColumns(ctx, conn)
	if err != nil {
		return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, err)
	}

	objects := make([]core.SchemaObject, 0, len(rawObjects))
	index := make(map[objKey]int, len(rawObjects))
	for _, o := range rawObjects {
		objects = append(objects, core.SchemaObject{
			Name: o.Name,
			Kind: o.Kind,
		})
		index[objKey{schema: o.Schema, name: o.Name}] = len(objects) - 1
	}
	for _, c := range rawCols {
		idx, ok := index[objKey{schema: c.Schema, name: c.Object}]
		if !ok {
			continue
		}
		objects[idx].Columns = append(objects[idx].Columns, core.SchemaColumn{
			Name:     c.Name,
			DataType: c.DataType,
			Nullable: c.Nullable,
		})
	}

	return core.Schema{
		TenantID:       meta.TenantID,
		SourceID:       meta.SourceID,
		AdapterID:      meta.AdapterID,
		AdapterVersion: meta.AdapterVersion,
		Objects:        objects,
	}, nil
}

type objKey struct {
	schema string
	name   string
}
