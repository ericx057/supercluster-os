package grpc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Values match crypto/tls.
const (
	tlsVersion12 uint16 = 0x0303
	tlsVersion13 uint16 = 0x0304
)

const (
	defaultStatementTimeout     = 30 * time.Second
	defaultMaxInFlight      int = 1000
	maxAllowedInFlight      int = 1_000_000
)

type AuthKind string

const (
	AuthBearer   AuthKind = "bearer"
	AuthMetadata AuthKind = "metadata"
	AuthMTLSOnly AuthKind = "mtls_only"
)

type OperationKind string

const (
	OperationQuery    OperationKind = "query"
	OperationMutation OperationKind = "mutation"
)

var hostEntryRE = regexp.MustCompile(
	`^(?:\*\.)?[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$`,
)

var pinSHA256RE = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

var methodPathRE = regexp.MustCompile(`^/[A-Za-z][A-Za-z0-9_.]*/[A-Za-z][A-Za-z0-9_]*$`)

// Lowercase only: gRPC normalises metadata keys, so uppercase would silently mismatch on the wire.
var metadataKeyRE = regexp.MustCompile(`^[a-z0-9][a-z0-9\-_.]*$`)

var rfc1918Networks = []*net.IPNet{
	cidr("10.0.0.0/8"),
	cidr("172.16.0.0/12"),
	cidr("192.168.0.0/16"),
}

func cidr(s string) *net.IPNet {
	_, n, err := net.ParseCIDR(s)
	if err != nil {
		panic("bad CIDR " + s + ": " + err.Error())
	}
	return n
}

type OperationSpec struct {
	Name                   string        `json:"name"`
	Kind                   OperationKind `json:"kind"`
	Method                 string        `json:"method"`
	RequestMessage         string        `json:"request_message"`
	IdempotencyMetadataKey string        `json:"idempotency_metadata_key,omitempty"`
}

type GrpcConfig struct {
	// DialFunc, when set, replaces the transport's guarded dialer. It is never parsed from options:
	// which networks are reachable is the host's decision, not the source's.
	DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

	Target            string
	AllowPlaintext    bool
	AllowedHosts      []string
	TLSMinVersion     uint16
	TLSPinSHA256      string
	MTLSCert          *base.Secret
	MTLSKey           *base.Secret
	Auth              AuthKind
	AuthToken         *base.Secret
	AuthMetadataKey   string
	AuthMetadataValue *base.Secret
	StatementTimeout  time.Duration
	MaxInFlight       int
	AllowReflection   bool
	DescriptorFiles   *protoregistry.Files
	EnableStreaming   bool
	Operations        []OperationSpec
}

// Rejections carry a stable grpc_config_<rule> token and never echo the offending value.
func ParseGrpcConfig(opts map[string]string) (GrpcConfig, error) {
	cfg := GrpcConfig{
		TLSMinVersion:    tlsVersion13,
		StatementTimeout: defaultStatementTimeout,
		MaxInFlight:      defaultMaxInFlight,
	}
	if err := parseTarget(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseBoolOpt(opts, "allow_plaintext", "grpc_config_allow_plaintext_invalid", &cfg.AllowPlaintext); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseAllowedHosts(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := enforcePlaintextScope(&cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseTLS(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseMTLS(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseAuth(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseTiming(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseBoolOpt(opts, "allow_reflection", "grpc_config_allow_reflection_invalid", &cfg.AllowReflection); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseDescriptors(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseBoolOpt(opts, "enable_streaming", "grpc_config_enable_streaming_invalid", &cfg.EnableStreaming); err != nil {
		return GrpcConfig{}, err
	}
	if err := parseOperations(opts, &cfg); err != nil {
		return GrpcConfig{}, err
	}
	return cfg, nil
}

func parseTarget(opts map[string]string, cfg *GrpcConfig) error {
	target := strings.TrimSpace(opts["target"])
	if target == "" {
		return core.New(core.INVALID_QUERY, "grpc_config_target_missing")
	}
	if strings.Contains(target, "://") {
		return core.New(core.INVALID_QUERY, "grpc_config_target_invalid")
	}
	host, port, err := net.SplitHostPort(target)
	if err != nil || host == "" || port == "" {
		return core.New(core.INVALID_QUERY, "grpc_config_target_invalid")
	}
	cfg.Target = target
	return nil
}

func parseAllowedHosts(opts map[string]string, cfg *GrpcConfig) error {
	raw := strings.TrimSpace(opts["allowed_hosts"])
	if raw == "" {
		return core.New(core.INVALID_QUERY, "grpc_config_allowed_hosts_required")
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		lower := strings.ToLower(p)
		if net.ParseIP(lower) == nil && !hostEntryRE.MatchString(lower) {
			return core.New(core.INVALID_QUERY, "grpc_config_allowed_hosts_invalid")
		}
		out = append(out, lower)
	}
	if len(out) == 0 {
		return core.New(core.INVALID_QUERY, "grpc_config_allowed_hosts_required")
	}
	host, _, _ := net.SplitHostPort(cfg.Target)
	if !hostMatchesAllowlist(strings.ToLower(host), out) {
		return core.New(core.INVALID_QUERY, "grpc_config_allowed_hosts_target_missing")
	}
	cfg.AllowedHosts = out
	return nil
}

func hostMatchesAllowlist(host string, list []string) bool {
	for _, entry := range list {
		if entry == host {
			return true
		}
		if strings.HasPrefix(entry, "*.") {
			suffix := entry[1:]
			if label, ok := strings.CutSuffix(host, suffix); ok && label != "" && !strings.Contains(label, ".") {
				return true
			}
		}
	}
	return false
}

func enforcePlaintextScope(cfg *GrpcConfig) error {
	if !cfg.AllowPlaintext {
		return nil
	}
	host, _, _ := net.SplitHostPort(cfg.Target)
	if isLoopbackOrPrivate(host) {
		return nil
	}
	return core.New(core.INVALID_QUERY, "grpc_config_plaintext_public_host")
}

// DNS names are rejected: we cannot know they resolve to a private address.
func isLoopbackOrPrivate(host string) bool {
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	if ip.IsLoopback() {
		return true
	}
	v4 := ip.To4()
	if v4 == nil {
		return false
	}
	for _, n := range rfc1918Networks {
		if n.Contains(v4) {
			return true
		}
	}
	return false
}

func parseTLS(opts map[string]string, cfg *GrpcConfig) error {
	if v, ok := opts["tls_min_version"]; ok && v != "" {
		switch v {
		case "1.2":
			cfg.TLSMinVersion = tlsVersion12
		case "1.3":
			cfg.TLSMinVersion = tlsVersion13
		default:
			return core.New(core.INVALID_QUERY, "grpc_config_tls_version_invalid")
		}
	}
	if v := strings.TrimSpace(opts["tls_pin_sha256"]); v != "" {
		if !pinSHA256RE.MatchString(v) {
			return core.New(core.INVALID_QUERY, "grpc_config_tls_pin_invalid")
		}
		cfg.TLSPinSHA256 = strings.ToLower(v)
	}
	return nil
}

// mtls_cert and mtls_key: both or neither.
func parseMTLS(opts map[string]string, cfg *GrpcConfig) error {
	cert := strings.TrimSpace(opts["mtls_cert"])
	key := strings.TrimSpace(opts["mtls_key"])
	if (cert == "") != (key == "") {
		return core.New(core.INVALID_QUERY, "grpc_config_mtls_partial")
	}
	if cert != "" {
		cfg.MTLSCert = base.NewSecret(cert)
		cfg.MTLSKey = base.NewSecret(key)
	}
	return nil
}

func parseAuth(opts map[string]string, cfg *GrpcConfig) error {
	raw, ok := opts["auth"]
	if !ok || strings.TrimSpace(raw) == "" {
		return core.New(core.INVALID_QUERY, "grpc_config_auth_required")
	}
	switch AuthKind(strings.TrimSpace(raw)) {
	case AuthBearer:
		token := strings.TrimSpace(opts["auth_token"])
		if token == "" {
			return core.New(core.INVALID_QUERY, "grpc_config_auth_token_missing")
		}
		cfg.Auth = AuthBearer
		cfg.AuthToken = base.NewSecret(token)
	case AuthMetadata:
		key := strings.TrimSpace(opts["auth_metadata_key"])
		val := strings.TrimSpace(opts["auth_metadata_value"])
		if key == "" {
			return core.New(core.INVALID_QUERY, "grpc_config_auth_metadata_key_missing")
		}
		if !metadataKeyRE.MatchString(key) {
			return core.New(core.INVALID_QUERY, "grpc_config_auth_metadata_key_invalid")
		}
		if val == "" {
			return core.New(core.INVALID_QUERY, "grpc_config_auth_metadata_value_missing")
		}
		cfg.Auth = AuthMetadata
		cfg.AuthMetadataKey = key
		cfg.AuthMetadataValue = base.NewSecret(val)
	case AuthMTLSOnly:
		if cfg.MTLSCert == nil || cfg.MTLSKey == nil {
			return core.New(core.INVALID_QUERY, "grpc_config_auth_mtls_material_missing")
		}
		cfg.Auth = AuthMTLSOnly
	default:
		return core.New(core.INVALID_QUERY, "grpc_config_auth_invalid")
	}
	return nil
}

func parseTiming(opts map[string]string, cfg *GrpcConfig) error {
	if v := strings.TrimSpace(opts["statement_timeout"]); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return core.New(core.INVALID_QUERY, "grpc_config_statement_timeout_invalid")
		}
		cfg.StatementTimeout = d
	}
	if v := strings.TrimSpace(opts["max_in_flight"]); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n > maxAllowedInFlight {
			return core.New(core.INVALID_QUERY, "grpc_config_max_in_flight_invalid")
		}
		cfg.MaxInFlight = n
	}
	return nil
}

func parseDescriptors(opts map[string]string, cfg *GrpcConfig) error {
	raw := strings.TrimSpace(opts["descriptor_set_b64"])
	if raw == "" {
		if cfg.AllowReflection {
			return nil
		}
		return core.New(core.INVALID_QUERY, "grpc_config_descriptor_set_required")
	}
	descriptorBytes, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return core.New(core.INVALID_QUERY, "grpc_config_descriptor_set_b64_invalid")
	}
	set := new(descriptorpb.FileDescriptorSet)
	if err := proto.Unmarshal(descriptorBytes, set); err != nil || len(set.File) == 0 {
		return core.New(core.INVALID_QUERY, "grpc_config_descriptor_set_parse_failed")
	}
	files := new(protoregistry.Files)
	for _, fileProto := range set.File {
		fd, err := protodesc.NewFile(fileProto, files)
		if err != nil {
			return core.New(core.INVALID_QUERY, "grpc_config_descriptor_set_parse_failed")
		}
		if err := files.RegisterFile(fd); err != nil {
			return core.New(core.INVALID_QUERY, "grpc_config_descriptor_set_parse_failed")
		}
	}
	cfg.DescriptorFiles = files
	return nil
}

func parseOperations(opts map[string]string, cfg *GrpcConfig) error {
	raw := strings.TrimSpace(opts["operations"])
	if raw == "" {
		return core.New(core.INVALID_QUERY, "grpc_config_operations_required")
	}
	var specs []OperationSpec
	if err := json.Unmarshal([]byte(raw), &specs); err != nil {
		return core.New(core.INVALID_QUERY, "grpc_config_operations_invalid_json")
	}
	if len(specs) == 0 {
		return core.New(core.INVALID_QUERY, "grpc_config_operations_empty")
	}
	seen := make(map[string]struct{}, len(specs))
	for i := range specs {
		op := &specs[i]
		op.Name = strings.TrimSpace(op.Name)
		op.Method = strings.TrimSpace(op.Method)
		op.RequestMessage = strings.TrimSpace(op.RequestMessage)
		op.IdempotencyMetadataKey = strings.TrimSpace(op.IdempotencyMetadataKey)
		if op.Name == "" {
			return core.New(core.INVALID_QUERY, "grpc_config_operation_name_missing")
		}
		switch op.Kind {
		case OperationQuery, OperationMutation:
		default:
			return core.New(core.INVALID_QUERY, "grpc_config_operation_kind_invalid")
		}
		if !methodPathRE.MatchString(op.Method) {
			return core.New(core.INVALID_QUERY, "grpc_config_operation_method_invalid")
		}
		if op.RequestMessage == "" {
			return core.New(core.INVALID_QUERY, "grpc_config_operation_request_message_missing")
		}
		if op.IdempotencyMetadataKey != "" && !metadataKeyRE.MatchString(op.IdempotencyMetadataKey) {
			return core.New(core.INVALID_QUERY, "grpc_config_operation_idempotency_key_invalid")
		}
		if _, dup := seen[op.Name]; dup {
			return core.New(core.INVALID_QUERY, "grpc_config_operation_duplicate")
		}
		seen[op.Name] = struct{}{}
	}
	cfg.Operations = specs
	return nil
}

func parseBoolOpt(opts map[string]string, key, invalidToken string, dst *bool) error {
	v := strings.TrimSpace(opts[key])
	if v == "" {
		return nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return core.New(core.INVALID_QUERY, invalidToken)
	}
	*dst = b
	return nil
}
