package grpc

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func minimalDescriptorSetB64(t *testing.T) string {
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
			Method: []*descriptorpb.MethodDescriptorProto{{
				Name:       proto.String("Ping"),
				InputType:  proto.String(".test.v1.PingRequest"),
				OutputType: proto.String(".test.v1.PingResponse"),
			}},
		}},
	}
	if _, err := protodesc.NewFile(file, new(protoregistry.Files)); err != nil {
		t.Fatalf("fixture invalid: %v", err)
	}
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{file}}
	bs, err := proto.Marshal(set)
	if err != nil {
		t.Fatalf("marshal FileDescriptorSet: %v", err)
	}
	return base64.StdEncoding.EncodeToString(bs)
}

func validHappyPathOptions(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		"target":             "grpc.example.test:443",
		"allowed_hosts":      "grpc.example.test",
		"auth":               "bearer",
		"auth_token":         "secret-token-do-not-log",
		"descriptor_set_b64": minimalDescriptorSetB64(t),
		"operations":         `[{"name":"Ping","kind":"query","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}]`,
	}
}

func TestParseGrpcConfig_HappyPath(t *testing.T) {
	t.Parallel()
	cfg, err := ParseGrpcConfig(validHappyPathOptions(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Target != "grpc.example.test:443" {
		t.Errorf("Target: got %q", cfg.Target)
	}
	if cfg.AllowPlaintext {
		t.Error("AllowPlaintext: want false by default")
	}
	if cfg.TLSMinVersion != tlsVersion13 {
		t.Errorf("TLSMinVersion: got %x, want 0x%x", cfg.TLSMinVersion, tlsVersion13)
	}
	if cfg.AllowReflection {
		t.Error("AllowReflection: want false by default")
	}
	if cfg.EnableStreaming {
		t.Error("EnableStreaming: want false by default")
	}
	if cfg.StatementTimeout != defaultStatementTimeout {
		t.Errorf("StatementTimeout: got %v, want %v", cfg.StatementTimeout, defaultStatementTimeout)
	}
	if cfg.MaxInFlight != defaultMaxInFlight {
		t.Errorf("MaxInFlight: got %d, want %d", cfg.MaxInFlight, defaultMaxInFlight)
	}
	if cfg.Auth != AuthBearer {
		t.Errorf("Auth: got %v", cfg.Auth)
	}
	if cfg.AuthToken == nil || cfg.AuthToken.Empty() {
		t.Error("AuthToken: must be a non-empty *base.Secret")
	}
	if len(cfg.Operations) != 1 {
		t.Fatalf("Operations: got %d, want 1", len(cfg.Operations))
	}
	if cfg.Operations[0].Name != "Ping" {
		t.Errorf("Operation name: got %q", cfg.Operations[0].Name)
	}
	if cfg.Operations[0].Kind != OperationQuery {
		t.Errorf("Operation kind: got %q", cfg.Operations[0].Kind)
	}
}

func TestParseGrpcConfig_HappyPath_SecretsRedacted(t *testing.T) {
	t.Parallel()
	cfg, err := ParseGrpcConfig(validHappyPathOptions(t))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := cfg.AuthToken.String(); got != "<redacted>" {
		t.Errorf("AuthToken.String() = %q, want <redacted>", got)
	}
}

func expectToken(t *testing.T, opts map[string]string, token string, leakedSecrets ...string) {
	t.Helper()
	_, err := ParseGrpcConfig(opts)
	if err == nil {
		t.Fatalf("expected token %s, got nil error", token)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
	if !strings.Contains(ce.Message, token) {
		t.Errorf("token %s not in error %q", token, ce.Message)
	}
	for _, s := range leakedSecrets {
		if strings.Contains(ce.Message, s) {
			t.Errorf("secret %q leaked into error %q", s, ce.Message)
		}
	}
}

func TestParseGrpcConfig_TargetMissing(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	delete(opts, "target")
	expectToken(t, opts, "grpc_config_target_missing")
}

func TestParseGrpcConfig_TargetSchemePrefixRejected(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["target"] = "https://grpc.example.test:443"
	expectToken(t, opts, "grpc_config_target_invalid")
}

func TestParseGrpcConfig_TargetMissingPort(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["target"] = "grpc.example.test"
	expectToken(t, opts, "grpc_config_target_invalid")
}

func TestParseGrpcConfig_AllowedHostsRequired(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	delete(opts, "allowed_hosts")
	expectToken(t, opts, "grpc_config_allowed_hosts_required")
}

func TestParseGrpcConfig_TargetHostNotInAllowedHosts(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allowed_hosts"] = "other.example.test"
	expectToken(t, opts, "grpc_config_allowed_hosts_target_missing")
}

func TestParseGrpcConfig_AllowedHostsWildcardAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allowed_hosts"] = "*.example.test"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("wildcard host should match: %v", err)
	}
	if len(cfg.AllowedHosts) == 0 {
		t.Error("AllowedHosts: parsed list empty")
	}
}

func TestHostMatchesAllowlist_WildcardSingleLabel(t *testing.T) {
	t.Parallel()
	list := []string{"*.example.com", "exact.test"}
	cases := map[string]bool{
		"a.example.com":   true,
		"exact.test":      true,
		"a.b.example.com": false,
		"example.com":     false,
		".example.com":    false,
		"a.exact.test":    false,
	}
	for host, want := range cases {
		if got := hostMatchesAllowlist(host, list); got != want {
			t.Errorf("hostMatchesAllowlist(%q) = %v, want %v", host, got, want)
		}
	}
}

func TestParseGrpcConfig_AllowedHostsInvalidEntry(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allowed_hosts"] = "grpc.example.test, NOT_A_HOST"
	expectToken(t, opts, "grpc_config_allowed_hosts_invalid")
}

func TestParseGrpcConfig_AllowPlaintextOnNonLoopback(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_plaintext"] = "true"
	opts["target"] = "203.0.113.5:443"
	opts["allowed_hosts"] = "203.0.113.5"
	expectToken(t, opts, "grpc_config_plaintext_public_host")
}

func TestParseGrpcConfig_AllowPlaintextLoopbackAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_plaintext"] = "true"
	opts["target"] = "127.0.0.1:443"
	opts["allowed_hosts"] = "127.0.0.1"
	if _, err := ParseGrpcConfig(opts); err != nil {
		t.Fatalf("loopback plaintext should be accepted: %v", err)
	}
}

func TestParseGrpcConfig_TLSVersionInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["tls_min_version"] = "1.1"
	expectToken(t, opts, "grpc_config_tls_version_invalid")
}

func TestParseGrpcConfig_TLSVersion12Accepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["tls_min_version"] = "1.2"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.TLSMinVersion != tlsVersion12 {
		t.Errorf("TLSMinVersion: got 0x%x", cfg.TLSMinVersion)
	}
}

func TestParseGrpcConfig_TLSPinInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["tls_pin_sha256"] = "tooshort"
	expectToken(t, opts, "grpc_config_tls_pin_invalid")
}

func TestParseGrpcConfig_TLSPinAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["tls_pin_sha256"] = strings.Repeat("a", 64)
	if _, err := ParseGrpcConfig(opts); err != nil {
		t.Fatalf("unexpected: %v", err)
	}
}

func TestParseGrpcConfig_MTLSPartialCertOnly(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["mtls_cert"] = "PEM-CERT"
	expectToken(t, opts, "grpc_config_mtls_partial", "PEM-CERT")
}

func TestParseGrpcConfig_MTLSPartialKeyOnly(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["mtls_key"] = "PEM-KEY"
	expectToken(t, opts, "grpc_config_mtls_partial", "PEM-KEY")
}

func TestParseGrpcConfig_MTLSBothAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["mtls_cert"] = "PEM-CERT-MATERIAL"
	opts["mtls_key"] = "PEM-KEY-MATERIAL"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.MTLSCert == nil || cfg.MTLSKey == nil {
		t.Error("mTLS material must be Secret-wrapped")
	}
}

func TestParseGrpcConfig_AuthRequired(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	delete(opts, "auth")
	expectToken(t, opts, "grpc_config_auth_required")
}

func TestParseGrpcConfig_AuthInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "oauth2"
	expectToken(t, opts, "grpc_config_auth_invalid")
}

func TestParseGrpcConfig_AuthBearerMissingToken(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "bearer"
	delete(opts, "auth_token")
	expectToken(t, opts, "grpc_config_auth_token_missing")
}

func TestParseGrpcConfig_AuthMetadataMissingKey(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "metadata"
	delete(opts, "auth_token")
	opts["auth_metadata_value"] = "x"
	expectToken(t, opts, "grpc_config_auth_metadata_key_missing")
}

func TestParseGrpcConfig_AuthMetadataMissingValue(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "metadata"
	delete(opts, "auth_token")
	opts["auth_metadata_key"] = "x-api-key"
	expectToken(t, opts, "grpc_config_auth_metadata_value_missing")
}

func TestParseGrpcConfig_AuthMetadataKeyUppercaseRejected(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "metadata"
	delete(opts, "auth_token")
	opts["auth_metadata_key"] = "X-API-KEY"
	opts["auth_metadata_value"] = "x"
	expectToken(t, opts, "grpc_config_auth_metadata_key_invalid")
}

func TestParseGrpcConfig_AuthMetadataAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "metadata"
	delete(opts, "auth_token")
	opts["auth_metadata_key"] = "x-api-key"
	opts["auth_metadata_value"] = "secret-meta-value"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.Auth != AuthMetadata {
		t.Errorf("Auth: got %v, want metadata", cfg.Auth)
	}
	if cfg.AuthMetadataValue == nil || cfg.AuthMetadataValue.Empty() {
		t.Error("AuthMetadataValue must be a non-empty Secret")
	}
}

func TestParseGrpcConfig_AuthMTLSOnlyRequiresMaterial(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "mtls_only"
	delete(opts, "auth_token")
	expectToken(t, opts, "grpc_config_auth_mtls_material_missing")
}

func TestParseGrpcConfig_AuthMTLSOnlyAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["auth"] = "mtls_only"
	delete(opts, "auth_token")
	opts["mtls_cert"] = "PEM-CERT"
	opts["mtls_key"] = "PEM-KEY"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.Auth != AuthMTLSOnly {
		t.Errorf("Auth: got %v", cfg.Auth)
	}
}

func TestParseGrpcConfig_StatementTimeoutInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["statement_timeout"] = "not-a-duration"
	expectToken(t, opts, "grpc_config_statement_timeout_invalid")
}

func TestParseGrpcConfig_StatementTimeoutNegative(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["statement_timeout"] = "-1s"
	expectToken(t, opts, "grpc_config_statement_timeout_invalid")
}

func TestParseGrpcConfig_StatementTimeoutAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["statement_timeout"] = "5s"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.StatementTimeout != 5*time.Second {
		t.Errorf("StatementTimeout: got %v", cfg.StatementTimeout)
	}
}

func TestParseGrpcConfig_MaxInFlightInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["max_in_flight"] = "abc"
	expectToken(t, opts, "grpc_config_max_in_flight_invalid")
}

func TestParseGrpcConfig_MaxInFlightNegative(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["max_in_flight"] = "-5"
	expectToken(t, opts, "grpc_config_max_in_flight_invalid")
}

func TestParseGrpcConfig_DescriptorSetRequiredWhenReflectionDisabled(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	delete(opts, "descriptor_set_b64")
	expectToken(t, opts, "grpc_config_descriptor_set_required")
}

func TestParseGrpcConfig_DescriptorSetBase64Invalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["descriptor_set_b64"] = "!!!not base64!!!"
	expectToken(t, opts, "grpc_config_descriptor_set_b64_invalid")
}

func TestParseGrpcConfig_DescriptorSetParseFailed(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["descriptor_set_b64"] = base64.StdEncoding.EncodeToString([]byte("not-a-fdset"))
	expectToken(t, opts, "grpc_config_descriptor_set_parse_failed")
}

func TestParseGrpcConfig_ReflectionTrueAllowsMissingDescriptorSet(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_reflection"] = "true"
	delete(opts, "descriptor_set_b64")
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("reflection should permit missing descriptor: %v", err)
	}
	if !cfg.AllowReflection {
		t.Error("AllowReflection: want true")
	}
}

func TestParseGrpcConfig_OperationsRequired(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	delete(opts, "operations")
	expectToken(t, opts, "grpc_config_operations_required")
}

func TestParseGrpcConfig_OperationsInvalidJSON(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[not-json`
	expectToken(t, opts, "grpc_config_operations_invalid_json")
}

func TestParseGrpcConfig_OperationsEmpty(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[]`
	expectToken(t, opts, "grpc_config_operations_empty")
}

func TestParseGrpcConfig_OperationNameMissing(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[{"kind":"query","method":"/x/y","request_message":"r"}]`
	expectToken(t, opts, "grpc_config_operation_name_missing")
}

func TestParseGrpcConfig_OperationKindInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[{"name":"n","kind":"subscribe","method":"/x/y","request_message":"r"}]`
	expectToken(t, opts, "grpc_config_operation_kind_invalid")
}

func TestParseGrpcConfig_OperationMethodInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[{"name":"n","kind":"query","method":"no-leading-slash","request_message":"r"}]`
	expectToken(t, opts, "grpc_config_operation_method_invalid")
}

func TestParseGrpcConfig_OperationRequestMessageMissing(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[{"name":"n","kind":"query","method":"/x/y"}]`
	expectToken(t, opts, "grpc_config_operation_request_message_missing")
}

func TestParseGrpcConfig_OperationDuplicate(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[
    {"name":"dup","kind":"query","method":"/x/y","request_message":"a"},
    {"name":"dup","kind":"mutation","method":"/x/z","request_message":"b"}
  ]`
	expectToken(t, opts, "grpc_config_operation_duplicate")
}

func TestParseGrpcConfig_StreamingFlagParsed(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["enable_streaming"] = "true"
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if !cfg.EnableStreaming {
		t.Error("EnableStreaming: want true")
	}
}

func TestParseGrpcConfig_AllowPlaintextInvalidBool(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_plaintext"] = "maybe"
	expectToken(t, opts, "grpc_config_allow_plaintext_invalid")
}

func TestParseGrpcConfig_AllowReflectionInvalidBool(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_reflection"] = "maybe"
	expectToken(t, opts, "grpc_config_allow_reflection_invalid")
}

func TestParseGrpcConfig_EnableStreamingInvalidBool(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["enable_streaming"] = "maybe"
	expectToken(t, opts, "grpc_config_enable_streaming_invalid")
}

func TestParseGrpcConfig_DescriptorSetFiles(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.DescriptorFiles == nil {
		t.Fatal("DescriptorFiles: want non-nil")
	}
	want := protoreflect.FullName("test.v1.Echo")
	var found bool
	cfg.DescriptorFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		for i := 0; i < fd.Services().Len(); i++ {
			if fd.Services().Get(i).FullName() == want {
				found = true
				return false
			}
		}
		return true
	})
	if !found {
		t.Errorf("descriptor missing service %s", want)
	}
}

func TestParseGrpcConfig_AllowedHostsAllEmpty(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allowed_hosts"] = " , , "
	expectToken(t, opts, "grpc_config_allowed_hosts_required")
}

func TestParseGrpcConfig_MaxInFlightTooLarge(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["max_in_flight"] = "99999999999"
	expectToken(t, opts, "grpc_config_max_in_flight_invalid")
}

func TestParseGrpcConfig_OperationIdempotencyKeyInvalid(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[{"name":"M","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest","idempotency_metadata_key":"X-NOT-LOWER"}]`
	expectToken(t, opts, "grpc_config_operation_idempotency_key_invalid")
}

func TestParseGrpcConfig_DescriptorSetMalformedFile(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	bad := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{{}}}
	bs, err := proto.Marshal(bad)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	opts["descriptor_set_b64"] = base64.StdEncoding.EncodeToString(bs)
	expectToken(t, opts, "grpc_config_descriptor_set_parse_failed")
}

func TestParseGrpcConfig_IPv6PublicPlaintextRejected(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_plaintext"] = "true"
	opts["target"] = "[2001:db8::1]:443"
	opts["allowed_hosts"] = "2001:db8::1"
	expectToken(t, opts, "grpc_config_plaintext_public_host")
}

func TestParseGrpcConfig_IPv6LoopbackPlaintextAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["allow_plaintext"] = "true"
	opts["target"] = "[::1]:443"
	opts["allowed_hosts"] = "::1"
	if _, err := ParseGrpcConfig(opts); err != nil {
		t.Fatalf("IPv6 loopback plaintext should be accepted: %v", err)
	}
}

func TestParseGrpcConfig_OperationKindMutationAccepted(t *testing.T) {
	t.Parallel()
	opts := validHappyPathOptions(t)
	opts["operations"] = `[{"name":"Mut","kind":"mutation","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest","idempotency_metadata_key":"x-idempotency"}]`
	cfg, err := ParseGrpcConfig(opts)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if cfg.Operations[0].Kind != OperationMutation {
		t.Errorf("Operation kind: got %v", cfg.Operations[0].Kind)
	}
	if cfg.Operations[0].IdempotencyMetadataKey != "x-idempotency" {
		t.Errorf("IdempotencyMetadataKey: got %q", cfg.Operations[0].IdempotencyMetadataKey)
	}
}
