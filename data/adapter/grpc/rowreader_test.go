package grpc

import (
	"context"
	"io"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type msgStream struct{ msgs []proto.Message }

func (s *msgStream) Recv(m proto.Message) error {
	if len(s.msgs) == 0 {
		return io.EOF
	}
	proto.Merge(m, s.msgs[0])
	s.msgs = s.msgs[1:]
	return nil
}

func (s *msgStream) Close() error { return nil }

func rowDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	field := func(name string, n int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string, repeated bool) *descriptorpb.FieldDescriptorProto {
		label := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
		if repeated {
			label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
		}
		f := &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(n), Label: label.Enum(), Type: typ.Enum()}
		if typeName != "" {
			f.TypeName = proto.String(typeName)
		}
		return f
	}
	syntax := "proto3"
	file := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("test/v1/row.proto"),
		Package:    proto.String("test.v1"),
		Syntax:     &syntax,
		Dependency: []string{"google/protobuf/timestamp.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Child"), Field: []*descriptorpb.FieldDescriptorProto{
				field("v", 1, descriptorpb.FieldDescriptorProto_TYPE_INT32, "", false),
			}},
			{Name: proto.String("Row"), Field: []*descriptorpb.FieldDescriptorProto{
				field("name", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", false),
				field("id", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", false),
				field("tags", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", true),
				field("child", 4, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.Child", false),
				field("at", 5, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", false),
				field("score", 6, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, "", false),
			}},
		},
	}
	fd, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("descriptor: %v", err)
	}
	return fd.Messages().ByName("Row")
}

func TestStreamResult_RowReader_DescriptorOrderAndNativeValues(t *testing.T) {
	t.Parallel()
	md := rowDescriptor(t)
	at := time.Date(2026, 3, 4, 5, 6, 7, 8, time.UTC)

	full := dynamicpb.NewMessage(md)
	full.Set(md.Fields().ByName("name"), protoreflect.ValueOfString("a"))
	full.Set(md.Fields().ByName("id"), protoreflect.ValueOfInt64(7))
	tags := full.Mutable(md.Fields().ByName("tags")).List()
	tags.Append(protoreflect.ValueOfString("x"))
	child := full.Mutable(md.Fields().ByName("child")).Message()
	child.Set(child.Descriptor().Fields().ByName("v"), protoreflect.ValueOfInt32(3))
	full.Set(md.Fields().ByName("at"), protoreflect.ValueOfMessage(timestamppb.New(at).ProtoReflect()))
	full.Set(md.Fields().ByName("score"), protoreflect.ValueOfFloat64(1.5))
	sparse := dynamicpb.NewMessage(md)
	sparse.Set(md.Fields().ByName("name"), protoreflect.ValueOfString("b"))

	rs := newStreamResult(&msgStream{msgs: []proto.Message{full, sparse}}, md)
	var r core.RowReader = rs
	var rows [][]any
	for rs.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	if err := rs.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if want := []string{"name", "id", "tags", "child", "at", "score"}; !reflect.DeepEqual(r.Columns(), want) {
		t.Fatalf("Columns = %v, want %v", r.Columns(), want)
	}
	want := [][]any{
		{"a", int64(7), `["x"]`, `{"v":3}`, at, 1.5},
		{"b", int64(0), `[]`, nil, nil, float64(0)},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %#v, want %#v", rows, want)
	}
}
