package grpc

import (
	"context"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func (a *GrpcAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	gc, err := castConnection(conn)
	if err != nil {
		return core.Schema{}, err
	}
	files, err := gc.descriptors.Files(ctx)
	if err != nil {
		return core.Schema{}, core.Wrap(core.SOURCE_UNAVAILABLE, err)
	}
	schema := core.Schema{
		SourceID:       gc.cfg.Target,
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		RefreshedAt:    time.Now().UTC(),
	}
	schema.Objects = collectServices(files)
	return schema, nil
}

func collectServices(files interface {
	RangeFiles(func(protoreflect.FileDescriptor) bool)
}) []core.SchemaObject {
	var objs []core.SchemaObject
	files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		services := fd.Services()
		for i := 0; i < services.Len(); i++ {
			svc := services.Get(i)
			obj := core.SchemaObject{
				Name: string(svc.FullName()),
				Kind: "service",
			}
			methods := svc.Methods()
			for j := 0; j < methods.Len(); j++ {
				m := methods.Get(j)
				obj.Columns = append(obj.Columns, core.SchemaColumn{
					Name:     string(m.Name()),
					DataType: string(m.Input().FullName()) + " -> " + string(m.Output().FullName()),
				})
			}
			objs = append(objs, obj)
		}
		return true
	})
	return objs
}
