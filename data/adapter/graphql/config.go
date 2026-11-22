package graphql

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Values match crypto/tls.
const (
	tlsVersion12 uint16 = 0x0303
	tlsVersion13 uint16 = 0x0304
)

const (
	defaultResponseCap            int64 = 10 << 20
	minResponseCap                int64 = 4 << 10
	defaultStreamThreshold        int64 = 1 << 20
	defaultRateLimitRPS           int   = 50
	defaultMaxRedirectHops        int   = 3
	maxMaxRedirectHops            int   = 10
	defaultStatementTimeout             = 30 * time.Second
	defaultMaxInFlight            int   = 1000
	maxAllowedInFlight            int   = 1_000_000
	defaultDepthMax               int   = 10
	maxDepthMax                   int   = 100
	defaultComplexityMax          int   = 1000
	maxComplexityMax              int   = 1_000_000
	defaultAllowIntrospectionFlag       = true
)

type AuthKind string

const (
	AuthBearer           AuthKind = "bearer"
	AuthBasic            AuthKind = "basic"
	AuthAPIKeyHeader     AuthKind = "api_key_header"           // #nosec G101 -- auth-kind enum name, not a credential
	AuthAPIKeyQuery      AuthKind = "api_key_query"            // #nosec G101 -- auth-kind enum name, not a credential
	AuthOAuthClientCreds AuthKind = "oauth_client_credentials" // #nosec G101 -- auth-kind enum name, not a credential
	AuthSigV4            AuthKind = "sigv4"
	AuthCustom           AuthKind = "custom"
)

type OperationKind string

const (
	OperationQuery        OperationKind = "query"
	OperationMutation     OperationKind = "mutation"
	OperationSubscription OperationKind = "subscription"
)

var hostEntryRE = regexp.MustCompile(`^(?:\*\.)?[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$`)

var pinSHA256RE = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

type VariableSpec struct {
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

type Operation struct {
	Name      string                  `json:"name"`
	Document  string                  `json:"document"`
	Kind      OperationKind           `json:"kind"`
	Variables map[string]VariableSpec `json:"variables,omitempty"`
}

type AuthSpec struct {
	Kind         AuthKind
	Username     string
	HeaderName   string
	ParamName    string
	TokenURL     string
	ClientID     string
	AccessKey    string
	Region       string
	Service      string
	CustomName   string
	Token        *base.Secret
	Password     *base.Secret
	ClientSecret *base.Secret
	SecretKey    *base.Secret
}

func (a *AuthSpec) Zeroize() {
	a.Token.Zeroize()
	a.Password.Zeroize()
	a.ClientSecret.Zeroize()
	a.SecretKey.Zeroize()
}

type GraphqlConfig struct {
	Endpoint             string
	AllowPlaintext       bool
	AllowedHosts         []string
	FollowRedirects      bool
	RedirectHosts        []string
	MaxRedirectHops      int
	ResponseCapBytes     int64
	StreamThresholdBytes int64
	TLSMinVersion        uint16
	TLSPinSHA256         string
	MTLSCert             string
	MTLSKey              *base.Secret
	RateLimitRPS         int
	Auth                 AuthSpec
	StatementTimeout     time.Duration
	MaxInFlight          int
	DepthMax             int
	ComplexityMax        int
	AllowIntrospection   bool
	SchemaDocument       string
	EnableSubscriptions  bool
	Operations           []Operation
}

func (c *GraphqlConfig) Zeroize() {
	c.Auth.Zeroize()
	c.MTLSKey.Zeroize()
}

// Rejections carry a stable graphql_config_<rule> token and never echo the offending value.
func ParseGraphqlConfig(cfg core.ConnectionConfig) (GraphqlConfig, error) {
	opts := cfg.Options
	if opts == nil {
		opts = map[string]string{}
	}
	var out GraphqlConfig

	rawEndpoint := strings.TrimSpace(opts["endpoint"])
	if rawEndpoint == "" {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_endpoint_missing")
	}
	u, err := url.Parse(rawEndpoint)
	if err != nil || u.Host == "" {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_endpoint_parse")
	}
	if u.User != nil {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_endpoint_userinfo")
	}
	switch u.Scheme {
	case "https":
	case "http":
	default:
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_endpoint_scheme")
	}

	allowPlaintext, err := parseBool(opts, "allow_plaintext", false, "graphql_config_allow_plaintext_invalid_bool")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.AllowPlaintext = allowPlaintext
	if u.Scheme == "http" && !plaintextHostAllowed(u.Hostname(), allowPlaintext) {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_endpoint_insecure")
	}
	out.Endpoint = canonicalEndpoint(u)

	hosts, herr := parseHostList(opts["allowed_hosts"])
	if herr != nil {
		return GraphqlConfig{}, herr
	}
	if len(hosts) == 0 {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_allowed_hosts_empty")
	}
	out.AllowedHosts = hosts
	if !hostInList(u.Hostname(), hosts) {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_allowed_hosts_base_missing")
	}

	followRedirects, err := parseBool(opts, "follow_redirects", false, "graphql_config_follow_redirects_invalid_bool")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.FollowRedirects = followRedirects
	if followRedirects {
		redirectHosts, rerr := parseHostList(opts["redirect_hosts"])
		if rerr != nil {
			return GraphqlConfig{}, rerr
		}
		if len(redirectHosts) == 0 {
			return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_redirect_hosts_required")
		}
		for _, h := range redirectHosts {
			if !hostInList(h, hosts) {
				return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_redirect_hosts_outside_allowed")
			}
		}
		out.RedirectHosts = redirectHosts
	}
	hops, err := parseInt(opts, "max_redirect_hops", defaultMaxRedirectHops, 1, maxMaxRedirectHops, "graphql_config_max_redirect_hops_invalid")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.MaxRedirectHops = hops

	responseCap, err := parseInt64(opts, "response_cap_bytes", defaultResponseCap, minResponseCap, "graphql_config_response_cap_parse", "graphql_config_response_cap_below_min")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.ResponseCapBytes = responseCap
	streamThreshold, err := parseInt64(opts, "stream_threshold_bytes", defaultStreamThreshold, 1, "graphql_config_stream_threshold_parse", "graphql_config_stream_threshold_below_min")
	if err != nil {
		return GraphqlConfig{}, err
	}
	if streamThreshold > responseCap {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_stream_threshold_above_cap")
	}
	out.StreamThresholdBytes = streamThreshold

	switch v := strings.TrimSpace(opts["tls_min_version"]); v {
	case "", "1.3":
		out.TLSMinVersion = tlsVersion13
	case "1.2":
		out.TLSMinVersion = tlsVersion12
	default:
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_tls_min_version_unsupported")
	}
	if pin := strings.TrimSpace(opts["tls_pin_sha256"]); pin != "" {
		if !pinSHA256RE.MatchString(pin) {
			return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_tls_pin_invalid")
		}
		out.TLSPinSHA256 = pin
	}
	mtlsCert := opts["mtls_cert"]
	mtlsKey := opts["mtls_key"]
	if mtlsCert != "" && mtlsKey == "" {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_mtls_key_missing")
	}
	if mtlsKey != "" && mtlsCert == "" {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_mtls_cert_missing")
	}
	out.MTLSCert = mtlsCert
	if mtlsKey != "" {
		out.MTLSKey = base.NewSecret(mtlsKey)
	}

	if s := opts["rate_limit_rps"]; s == "" {
		out.RateLimitRPS = defaultRateLimitRPS
	} else {
		n, perr := strconv.Atoi(s)
		if perr != nil || n < 0 {
			return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_rate_limit_invalid")
		}
		out.RateLimitRPS = n
	}

	authSpec, aerr := parseAuth(opts, hosts)
	if aerr != nil {
		return GraphqlConfig{}, aerr
	}
	out.Auth = authSpec

	if s := opts["statement_timeout"]; s == "" {
		out.StatementTimeout = defaultStatementTimeout
	} else {
		d, perr := time.ParseDuration(s)
		if perr != nil || d <= 0 {
			return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_statement_timeout_invalid")
		}
		out.StatementTimeout = d
	}

	if s := opts["max_in_flight"]; s == "" {
		out.MaxInFlight = defaultMaxInFlight
	} else {
		n, perr := strconv.Atoi(s)
		if perr != nil || n <= 0 || n >= maxAllowedInFlight {
			return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_max_in_flight_invalid")
		}
		out.MaxInFlight = n
	}

	depth, err := parseInt(opts, "depth_max", defaultDepthMax, 1, maxDepthMax, "graphql_config_depth_max_invalid")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.DepthMax = depth

	complexity, err := parseInt(opts, "complexity_max", defaultComplexityMax, 1, maxComplexityMax, "graphql_config_complexity_max_invalid")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.ComplexityMax = complexity

	allowIntrospection, err := parseBool(opts, "allow_introspection", defaultAllowIntrospectionFlag, "graphql_config_allow_introspection_invalid_bool")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.AllowIntrospection = allowIntrospection
	schemaDoc := strings.TrimSpace(opts["schema_document"])
	if !allowIntrospection && schemaDoc == "" {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_schema_document_required")
	}
	out.SchemaDocument = schemaDoc

	enableSubs, err := parseBool(opts, "enable_subscriptions", false, "graphql_config_enable_subscriptions_invalid_bool")
	if err != nil {
		return GraphqlConfig{}, err
	}
	out.EnableSubscriptions = enableSubs

	ops, oerr := parseOperations(opts["operations"])
	if oerr != nil {
		return GraphqlConfig{}, oerr
	}
	out.Operations = ops

	if enableSubs && !hasSubscription(ops) {
		return GraphqlConfig{}, core.New(core.INVALID_QUERY, "graphql_config_subscriptions_no_op")
	}

	return out, nil
}

func canonicalEndpoint(u *url.URL) string {
	s := u.String()
	if strings.HasSuffix(s, "/") && len(s) > len(u.Scheme+"://") {
		s = strings.TrimRight(s, "/")
	}
	return s
}

func plaintextHostAllowed(host string, allow bool) bool {
	if !allow {
		return false
	}
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasPrefix(h, "127.") {
		return true
	}
	if strings.HasPrefix(h, "10.") || strings.HasPrefix(h, "192.168.") {
		return true
	}
	return inPrivate172Block(h)
}

// inPrivate172Block reports whether host is in the RFC 1918 range 172.16.0.0/12.
func inPrivate172Block(host string) bool {
	if !strings.HasPrefix(host, "172.") {
		return false
	}
	parts := strings.SplitN(host, ".", 4)
	if len(parts) < 2 {
		return false
	}
	secondOctet, err := strconv.Atoi(parts[1])
	return err == nil && secondOctet >= 16 && secondOctet <= 31
}

func parseBool(opts map[string]string, key string, def bool, token string) (bool, error) {
	v, ok := opts[key]
	if !ok || v == "" {
		return def, nil
	}
	switch v {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, core.New(core.INVALID_QUERY, token)
	}
}

func parseInt(opts map[string]string, key string, def, lo, hi int, token string) (int, error) {
	s, ok := opts[key]
	if !ok || s == "" {
		return def, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < lo || n > hi {
		return 0, core.New(core.INVALID_QUERY, token)
	}
	return n, nil
}

func parseInt64(opts map[string]string, key string, def, min int64, parseTok, minTok string) (int64, error) {
	s, ok := opts[key]
	if !ok || s == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, core.New(core.INVALID_QUERY, parseTok)
	}
	if n < min {
		return 0, core.New(core.INVALID_QUERY, minTok)
	}
	return n, nil
}

func parseHostList(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		h := strings.ToLower(strings.TrimSpace(p))
		h = strings.TrimSuffix(h, ".")
		if h == "" {
			continue
		}
		if !hostEntryRE.MatchString(h) {
			return nil, core.New(core.INVALID_QUERY, "graphql_config_allowed_hosts_invalid")
		}
		if _, dup := seen[h]; dup {
			continue
		}
		seen[h] = struct{}{}
		out = append(out, h)
	}
	return out, nil
}

func hostInList(host string, list []string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	for _, e := range list {
		if e == h {
			return true
		}
		if strings.HasPrefix(e, "*.") {
			suffix := e[1:]
			if strings.HasSuffix(h, suffix) {
				prefix := strings.TrimSuffix(h, suffix)
				if prefix != "" && !strings.Contains(prefix, ".") {
					return true
				}
			}
		}
	}
	return false
}

// The OAuth token URL must be in the AllowList so a misconfigured source cannot escape the SSRF perimeter.
func parseAuth(opts map[string]string, allowed []string) (AuthSpec, error) {
	kind := AuthKind(strings.TrimSpace(opts["auth"]))
	if kind == "" {
		return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_missing")
	}
	spec := AuthSpec{Kind: kind}
	switch kind {
	case AuthBearer:
		token := opts["auth_token"]
		if token == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		spec.Token = base.NewSecret(token)
	case AuthBasic:
		user := opts["auth_user"]
		password := opts["auth_password"]
		if user == "" || password == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		spec.Username = user
		spec.Password = base.NewSecret(password)
	case AuthAPIKeyHeader:
		headerName := opts["auth_header_name"]
		token := opts["auth_token"]
		if headerName == "" || token == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		spec.HeaderName = headerName
		spec.Token = base.NewSecret(token)
	case AuthAPIKeyQuery:
		paramName := opts["auth_param_name"]
		token := opts["auth_token"]
		if paramName == "" || token == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		spec.ParamName = paramName
		spec.Token = base.NewSecret(token)
	case AuthOAuthClientCreds:
		tokenURL := strings.TrimSpace(opts["auth_token_url"])
		clientID := opts["auth_client_id"]
		clientSecret := opts["auth_client_secret"]
		if tokenURL == "" || clientID == "" || clientSecret == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		parsedTokenURL, perr := url.Parse(tokenURL)
		if perr != nil || parsedTokenURL.Host == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_oauth_url_parse")
		}
		if parsedTokenURL.Scheme != "https" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_oauth_url_insecure")
		}
		if !hostInList(parsedTokenURL.Hostname(), allowed) {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_oauth_url_host_not_allowed")
		}
		spec.TokenURL = tokenURL
		spec.ClientID = clientID
		spec.ClientSecret = base.NewSecret(clientSecret)
	case AuthSigV4:
		accessKey := opts["auth_access_key"]
		secretKey := opts["auth_secret_key"]
		region := opts["auth_region"]
		service := opts["auth_service"]
		if accessKey == "" || secretKey == "" || region == "" || service == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		spec.AccessKey = accessKey
		spec.SecretKey = base.NewSecret(secretKey)
		spec.Region = region
		spec.Service = service
	case AuthCustom:
		customName := strings.TrimSpace(opts["auth_custom_name"])
		if customName == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_param_missing")
		}
		spec.CustomName = customName
	default:
		return AuthSpec{}, core.New(core.INVALID_QUERY, "graphql_config_auth_unknown")
	}
	return spec, nil
}

func parseOperations(raw string) ([]Operation, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, core.New(core.INVALID_QUERY, "graphql_config_operations_missing")
	}
	var ops []Operation
	if err := json.Unmarshal([]byte(s), &ops); err != nil {
		return nil, core.New(core.INVALID_QUERY, "graphql_config_operations_parse")
	}
	if len(ops) == 0 {
		return nil, core.New(core.INVALID_QUERY, "graphql_config_operations_missing")
	}
	seen := make(map[string]struct{}, len(ops))
	for i := range ops {
		op := &ops[i]
		op.Name = strings.TrimSpace(op.Name)
		op.Document = strings.TrimSpace(op.Document)
		if op.Name == "" {
			return nil, core.New(core.INVALID_QUERY, "graphql_config_operation_name_missing")
		}
		if op.Document == "" {
			return nil, core.New(core.INVALID_QUERY, "graphql_config_operation_document_missing")
		}
		switch op.Kind {
		case OperationQuery, OperationMutation, OperationSubscription:
		default:
			return nil, core.New(core.INVALID_QUERY, "graphql_config_operation_kind_invalid")
		}
		if _, dup := seen[op.Name]; dup {
			return nil, core.New(core.INVALID_QUERY, "graphql_config_operation_duplicate")
		}
		seen[op.Name] = struct{}{}
		for _, vs := range op.Variables {
			if strings.TrimSpace(vs.Type) == "" {
				return nil, core.New(core.INVALID_QUERY, "graphql_config_operation_variable_type_missing")
			}
		}
	}
	return ops, nil
}

func hasSubscription(ops []Operation) bool {
	for _, op := range ops {
		if op.Kind == OperationSubscription {
			return true
		}
	}
	return false
}
