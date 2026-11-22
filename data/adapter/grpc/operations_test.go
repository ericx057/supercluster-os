package grpc

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func happyOperations() []OperationSpec {
	return []OperationSpec{{
		Name:           "Ping",
		Kind:           OperationQuery,
		Method:         "/test.v1.Echo/Ping",
		RequestMessage: "test.v1.PingRequest",
	}}
}

func TestOperationRegistry_Build_HappyPath(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	reg, err := NewOperationRegistry(happyOperations(), files)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	op, err := reg.Resolve("Ping")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if op.Method == nil {
		t.Fatal("Method descriptor is nil")
	}
	if op.Input == nil {
		t.Fatal("Input descriptor is nil")
	}
	if string(op.Method.Name()) != "Ping" {
		t.Errorf("method name: got %s", op.Method.Name())
	}
	if string(op.Input.FullName()) != "test.v1.PingRequest" {
		t.Errorf("input full name: got %s", op.Input.FullName())
	}
}

func TestOperationRegistry_Build_MethodNotFound(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	specs := happyOperations()
	specs[0].Method = "/test.v1.Echo/Missing"
	expectOperationToken(t, specs, files, "grpc_operation_method_not_found")
}

func TestOperationRegistry_Build_ServiceNotFound(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	specs := happyOperations()
	specs[0].Method = "/nope.NoService/Ping"
	expectOperationToken(t, specs, files, "grpc_operation_method_not_found")
}

func TestOperationRegistry_Build_RequestTypeUnknown(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	specs := happyOperations()
	specs[0].RequestMessage = "test.v1.Nope"
	expectOperationToken(t, specs, files, "grpc_operation_request_type_unknown")
}

func TestOperationRegistry_Build_RequestTypeMismatch(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	specs := happyOperations()
	specs[0].RequestMessage = "test.v1.PingResponse"
	expectOperationToken(t, specs, files, "grpc_operation_request_type_mismatch")
}

func TestOperationRegistry_Build_NilFilesReturnsError(t *testing.T) {
	t.Parallel()
	_, err := NewOperationRegistry(happyOperations(), nil)
	if err == nil {
		t.Error("expected error for nil files")
	}
}

func TestOperationRegistry_Resolve_UnknownOperation(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	reg, err := NewOperationRegistry(happyOperations(), files)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	_, err = reg.Resolve("ghost")
	if err == nil {
		t.Fatal("expected error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code: got %v", ce.Code)
	}
	if !strings.Contains(ce.Message, "grpc_operation_unknown") {
		t.Errorf("token grpc_operation_unknown not in %q", ce.Message)
	}
}

func TestOperationRegistry_Names(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)
	reg, err := NewOperationRegistry(happyOperations(), files)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	names := reg.Names()
	if len(names) != 1 || names[0] != "Ping" {
		t.Errorf("names: got %v, want [Ping]", names)
	}
}

func TestOperationRegistry_Build_MalformedMethodPath(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)

	cases := []string{
		"no-leading-slash",
		"/only-one-segment",
		"/svc/",
	}
	for _, m := range cases {
		t.Run(m, func(t *testing.T) {
			specs := happyOperations()
			specs[0].Method = m
			expectOperationToken(t, specs, files, "grpc_operation_method_invalid")
		})
	}
}

func expectOperationToken(t *testing.T, specs []OperationSpec, files *protoregistry.Files, token string) {
	t.Helper()
	_, err := NewOperationRegistry(specs, files)
	if err == nil {
		t.Fatalf("expected error with token %s", token)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code: got %v", ce.Code)
	}
	if !strings.Contains(ce.Message, token) {
		t.Errorf("token %s not in %q", token, ce.Message)
	}
}
