package grpc

import (
	"context"
	"encoding/base64"
	"io"
	"reflect"
	"slices"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const grpcRedactYAML = `
schema_version: 1
agents:
  reader:
    sources:
      grpc_prod:
        operations:
          - verb: read
            tables: ["Ping"]
            columns:
              exclude: [ssn]
`

func rowsDescriptorSetB64(t *testing.T) string {
	t.Helper()
	field := func(name string, n int32, typ descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(n),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: typ.Enum()}
	}
	syntax := "proto3"
	file := &descriptorpb.FileDescriptorProto{
		Name: proto.String("test/v1/rows.proto"), Package: proto.String("test.v1"), Syntax: &syntax,
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Req"), Field: []*descriptorpb.FieldDescriptorProto{field("message", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING)}},
			{Name: proto.String("Row"), Field: []*descriptorpb.FieldDescriptorProto{
				field("id", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64),
				field("tenant_id", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING),
				field("ssn", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING),
			}},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Rows"), Method: []*descriptorpb.MethodDescriptorProto{{
			Name: proto.String("List"), InputType: proto.String(".test.v1.Req"), OutputType: proto.String(".test.v1.Row"),
		}}}},
	}
	if _, err := protodesc.NewFile(file, new(protoregistry.Files)); err != nil {
		t.Fatalf("fixture invalid: %v", err)
	}
	bs, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{file}})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(bs)
}

type fieldStream struct{ recs []map[string]any }

func (s *fieldStream) Recv(m proto.Message) error {
	if len(s.recs) == 0 {
		return io.EOF
	}
	pm := m.ProtoReflect()
	for k, v := range s.recs[0] {
		pm.Set(pm.Descriptor().Fields().ByName(protoreflect.Name(k)), protoreflect.ValueOf(v))
	}
	s.recs = s.recs[1:]
	return nil
}

func (s *fieldStream) Close() error { return nil }

func gatedGrpcStream(t *testing.T, yaml string, recs []map[string]any) ([]string, [][]any, error) {
	t.Helper()
	drv := fakeDriver{streamFn: func(context.Context, string, proto.Message, metadata.MD) (Stream, error) {
		return &fieldStream{recs: recs}, nil
	}}
	svc := buildGrpcPolicyService(t, yaml, "acme", "reader")
	a := newGatedGrpcAdapter(t, drv, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	cfg := connectionConfigFromOpts(t)
	cfg.Options["enable_streaming"] = "true"
	cfg.Options["descriptor_set_b64"] = rowsDescriptorSetB64(t)
	cfg.Options["operations"] = `[{"name":"Ping","kind":"query","method":"/test.v1.Rows/List","request_message":"test.v1.Req"}]`
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	rs, err := a.Stream(context.Background(), conn, happyQuery())
	if err != nil {
		return nil, nil, err
	}
	defer rs.Close()
	r := rs.(core.RowReader)
	var rows [][]any
	for rs.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	return r.Columns(), rows, rs.Err()
}

func TestStreamGate_TenantRowFilterYieldsOnlyMatchingRows(t *testing.T) {
	cols, rows, err := gatedGrpcStream(t, grpcRowFilterYAML, []map[string]any{
		{"id": int64(1), "tenant_id": "acme"}, {"id": int64(2), "tenant_id": "other"}, {"id": int64(3)}, {"id": int64(4), "tenant_id": "acme"},
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	want := [][]any{{int64(1), "acme", ""}, {int64(4), "acme", ""}}
	if !reflect.DeepEqual(cols, []string{"id", "tenant_id", "ssn"}) || !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v %v, want %v", cols, rows, want)
	}
}

func TestStreamGate_RedactedColumnNeverAppears(t *testing.T) {
	cols, rows, err := gatedGrpcStream(t, grpcRedactYAML, []map[string]any{{"id": int64(1), "ssn": "111"}})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if slices.Contains(cols, "ssn") || !reflect.DeepEqual(rows, [][]any{{int64(1), ""}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}
