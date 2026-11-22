package grpc_test

import (
	"encoding/base64"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/grpc"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func conformanceDescriptorSetB64(t *testing.T) string {
	t.Helper()
	syntax := "proto3"
	file := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("test/v1/echo.proto"),
		Package: proto.String("test.v1"),
		Syntax:  &syntax,
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("PingRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:   proto.String("message"),
						Number: proto.Int32(1),
						Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					},
				},
			},
			{Name: proto.String("PingResponse")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("Echo"),
			Method: []*descriptorpb.MethodDescriptorProto{
				{Name: proto.String("Ping"), InputType: proto.String(".test.v1.PingRequest"), OutputType: proto.String(".test.v1.PingResponse")},
				{Name: proto.String("Slow"), InputType: proto.String(".test.v1.PingRequest"), OutputType: proto.String(".test.v1.PingResponse")},
			},
		}},
	}
	bs, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{file}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return base64.StdEncoding.EncodeToString(bs)
}

const conformanceOperations = `[
  {"name":"ping","kind":"query","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"},
  {"name":"Q","kind":"query","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"},
  {"name":"M","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest","idempotency_metadata_key":"x-idem"},
  {"name":"Slow","kind":"query","method":"/test.v1.Echo/Slow","request_message":"test.v1.PingRequest"}
]`

func TestGrpc_Conformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Suite{
		Factory: func(t *testing.T) core.Adapter {
			a, err := grpc.New(
				grpc.WithDriver(conformanceDriver{}),
				grpc.WithObserver(conformanceObserver{}),
				grpc.WithSandbox(conformanceSandbox{}),
				grpc.WithAdapterVersion("conformance"),
			)
			if err != nil {
				t.Fatalf("grpc.New: %v", err)
			}
			return a
		},
		Config: core.ConnectionConfig{
			Tenant:    "conf-tenant",
			SourceID:  "conf-source",
			AdapterID: "grpc",
			Options: map[string]string{
				"target":             "grpc.example.test:443",
				"allowed_hosts":      "grpc.example.test",
				"auth":               "bearer",
				"auth_token":         "conf-token",
				"descriptor_set_b64": conformanceDescriptorSetB64(t),
				"operations":         conformanceOperations,
			},
		},
		ValidQuery: core.Query{
			Source:    "conf-source",
			Target:    "Q",
			Operation: core.OperationSelect,
			Parameters: map[string]core.FilterValue{
				"message": core.NewStringFilterValue("hello"),
			},
		},
		InvalidQuery: core.Query{
			Source:    "conf-source",
			Target:    "ghost",
			Operation: core.OperationSelect,
		},
		ValidMutation: core.Mutation{
			Source:         "conf-source",
			Target:         "M",
			Verb:           core.MutationVerbUpsert,
			IdempotencyKey: "idem-conf",
			Record: map[string]core.FilterValue{
				"message": core.NewStringFilterValue("write"),
			},
		},
	})
}
