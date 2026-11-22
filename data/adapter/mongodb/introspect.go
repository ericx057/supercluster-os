package mongodb

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func (a *MongoDBAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	mc, ok := conn.(*mongoConnection)
	if !ok {
		return core.Schema{}, core.New(core.INTERNAL_ERROR, "introspect_wrong_connection_type")
	}
	lister := &mongoLister{db: mc.db, errs: a.errs}
	sampler := &mongoSampler{db: mc.db, cfg: mc.cfg, errs: a.errs}
	return base.SampledIntrospect(
		ctx,
		mc.tenantID,
		mc.sourceID,
		a.ID(),
		lister,
		sampler,
		a.SampleSize(),
	)
}

type mongoLister struct {
	db   Database
	errs *ErrMap
}

func (l *mongoLister) ListCollections(ctx context.Context) ([]base.CollectionInfo, error) {
	names, err := l.db.ListCollectionNames(ctx)
	if err != nil {
		return nil, l.errs.Wrap(err)
	}
	out := make([]base.CollectionInfo, 0, len(names))
	for _, name := range names {
		coll := l.db.Collection(name)
		count, countErr := coll.EstimatedDocumentCount(ctx)
		if countErr != nil {
			count = 0
		}
		out = append(out, base.CollectionInfo{
			Name:           name,
			EstimatedCount: int(count),
		})
	}
	return out, nil
}

type mongoSampler struct {
	db   Database
	cfg  MongoConfig
	errs *ErrMap
}

func (s *mongoSampler) SampleCollection(ctx context.Context, info base.CollectionInfo, sampleSize int) ([]core.SchemaColumn, error) {
	if explicit, ok := s.cfg.ExplicitSchema[info.Name]; ok {
		out := make([]core.SchemaColumn, len(explicit))
		copy(out, explicit)
		return out, nil
	}
	cursor, err := s.db.Collection(info.Name).Sample(ctx, sampleSize)
	if err != nil {
		return nil, s.errs.Wrap(err)
	}
	defer func() { _ = cursor.Close(context.Background()) }()

	fieldTypes := map[string]map[string]struct{}{}
	for cursor.Next(ctx) {
		doc, decErr := cursor.Decode()
		if decErr != nil {
			return nil, s.errs.Wrap(decErr)
		}
		for k, v := range doc {
			if _, ok := fieldTypes[k]; !ok {
				fieldTypes[k] = map[string]struct{}{}
			}
			fieldTypes[k][bsonTypeOf(v)] = struct{}{}
		}
	}
	if cerr := cursor.Err(); cerr != nil {
		return nil, s.errs.Wrap(cerr)
	}

	cols := make([]core.SchemaColumn, 0, len(fieldTypes))
	for name, types := range fieldTypes {
		cols = append(cols, core.SchemaColumn{
			Name:     name,
			DataType: collapseTypes(types),
			Nullable: true,
		})
	}
	return cols, nil
}

const bsonTypeMixed = "BSON.Mixed"

func bsonTypeOf(v any) string {
	if v == nil {
		return "BSON.Null"
	}
	switch v.(type) {
	case string:
		return "BSON.String"
	case int64:
		return "BSON.Int64"
	case int32, int:
		return "BSON.Int32"
	case float64, float32:
		return "BSON.Double"
	case bool:
		return "BSON.Bool"
	case []byte:
		return "BSON.Bytes"
	case time.Time:
		return "BSON.DateTime"
	case map[string]any:
		return "BSON.Document"
	case []any:
		return "BSON.Array"
	}
	return bsonTypeMixed
}

func collapseTypes(types map[string]struct{}) string {
	if len(types) == 1 {
		for t := range types {
			return t
		}
	}
	return bsonTypeMixed
}
