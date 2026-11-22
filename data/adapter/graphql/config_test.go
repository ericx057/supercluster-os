package graphql

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func cc(opts map[string]string) core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:   "t1",
		SourceID: "graphql-src-1",
		Options:  opts,
	}
}

func opsJSON(t *testing.T, ops []map[string]any) string {
	t.Helper()
	b, err := json.Marshal(ops)
	if err != nil {
		t.Fatalf("opsJSON: %v", err)
	}
	return string(b)
}

func defaultOps(t *testing.T) string {
	return opsJSON(t, []map[string]any{
		{"name": "GetUser", "document": "query GetUser($id:Int!){ user(id:$id){ id } }", "kind": "query",
			"variables": map[string]any{"id": map[string]any{"type": "Int!", "required": true}}},
	})
}

func baseOpts(t *testing.T) map[string]string {
	return map[string]string{
		"endpoint":      "https://api.example.test/graphql",
		"allowed_hosts": "api.example.test",
		"auth":          "bearer",
		"auth_token":    "tk_dummy",
		"operations":    defaultOps(t),
	}
}

func withOpts(t *testing.T, extra map[string]string, omit ...string) map[string]string {
	o := baseOpts(t)
	for _, k := range omit {
		delete(o, k)
	}
	for k, v := range extra {
		o[k] = v
	}
	return o
}

func mustReject(t *testing.T, opts map[string]string, token string) {
	t.Helper()
	_, err := ParseGraphqlConfig(cc(opts))
	if err == nil {
		t.Fatalf("expected error with token %q, got nil", token)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Fatalf("expected INVALID_QUERY, got %s", ce.Code)
	}
	if !strings.Contains(ce.Error(), token) {
		t.Fatalf("expected token %q in error, got %s", token, ce.Error())
	}
}

func mustParse(t *testing.T, opts map[string]string) GraphqlConfig {
	t.Helper()
	c, err := ParseGraphqlConfig(cc(opts))
	if err != nil {
		t.Fatalf("ParseGraphqlConfig: %v", err)
	}
	return c
}

func TestParseGraphqlConfig_Minimal_OK(t *testing.T) {
	c := mustParse(t, baseOpts(t))
	if c.Endpoint == "" {
		t.Fatal("Endpoint empty")
	}
	if len(c.AllowedHosts) == 0 {
		t.Fatal("AllowedHosts empty")
	}
	if c.FollowRedirects {
		t.Fatal("FollowRedirects must default false")
	}
	if c.ResponseCapBytes != defaultResponseCap {
		t.Fatalf("ResponseCapBytes default = %d, want %d", c.ResponseCapBytes, defaultResponseCap)
	}
	if c.StreamThresholdBytes != defaultStreamThreshold {
		t.Fatalf("StreamThresholdBytes default = %d, want %d", c.StreamThresholdBytes, defaultStreamThreshold)
	}
	if c.TLSMinVersion != tlsVersion13 {
		t.Fatalf("TLSMinVersion default = %d, want %d (1.3)", c.TLSMinVersion, tlsVersion13)
	}
	if c.RateLimitRPS != defaultRateLimitRPS {
		t.Fatalf("RateLimitRPS default = %d, want %d", c.RateLimitRPS, defaultRateLimitRPS)
	}
	if c.MaxRedirectHops != defaultMaxRedirectHops {
		t.Fatalf("MaxRedirectHops default = %d, want %d", c.MaxRedirectHops, defaultMaxRedirectHops)
	}
	if c.StatementTimeout != defaultStatementTimeout {
		t.Fatalf("StatementTimeout default = %v, want %v", c.StatementTimeout, defaultStatementTimeout)
	}
	if c.MaxInFlight != defaultMaxInFlight {
		t.Fatalf("MaxInFlight default = %d, want %d", c.MaxInFlight, defaultMaxInFlight)
	}
	if c.DepthMax != defaultDepthMax {
		t.Fatalf("DepthMax default = %d, want %d", c.DepthMax, defaultDepthMax)
	}
	if c.ComplexityMax != defaultComplexityMax {
		t.Fatalf("ComplexityMax default = %d, want %d", c.ComplexityMax, defaultComplexityMax)
	}
	if !c.AllowIntrospection {
		t.Fatal("AllowIntrospection must default true")
	}
	if c.EnableSubscriptions {
		t.Fatal("EnableSubscriptions must default false")
	}
	if len(c.Operations) != 1 || c.Operations[0].Name != "GetUser" {
		t.Fatalf("Operations not parsed: %+v", c.Operations)
	}
}

func TestParseGraphqlConfig_AllOptionalsSet_OK(t *testing.T) {
	opts := withOpts(t, map[string]string{
		"allow_plaintext":        "false",
		"follow_redirects":       "true",
		"allowed_hosts":          "api.example.test,r.example.test",
		"redirect_hosts":         "r.example.test",
		"max_redirect_hops":      "5",
		"response_cap_bytes":     "20971520",
		"stream_threshold_bytes": "524288",
		"tls_min_version":        "1.2",
		"tls_pin_sha256":         strings.Repeat("a", 64),
		"mtls_cert":              "PEM-cert",
		"mtls_key":               "PEM-key",
		"rate_limit_rps":         "100",
		"statement_timeout":      "10s",
		"max_in_flight":          "500",
		"depth_max":              "15",
		"complexity_max":         "2000",
		"allow_introspection":    "false",
		"schema_document":        "type Query { user(id:Int!): User } type User { id: ID }",
		"enable_subscriptions":   "true",
		"operations": opsJSON(t, []map[string]any{
			{"name": "GetUser", "document": "query GetUser($id:Int!){user(id:$id){id}}", "kind": "query"},
			{"name": "OnUser", "document": "subscription OnUser{userAdded{id}}", "kind": "subscription"},
		}),
	})
	c := mustParse(t, opts)
	if !c.FollowRedirects || c.MaxRedirectHops != 5 || c.TLSMinVersion != tlsVersion12 {
		t.Fatalf("expected all overrides, got %+v", c)
	}
	if c.MTLSCert == "" || c.MTLSKey == nil || c.MTLSKey.Empty() {
		t.Fatal("mTLS pair lost")
	}
	if c.RateLimitRPS != 100 || c.MaxInFlight != 500 || c.DepthMax != 15 || c.ComplexityMax != 2000 {
		t.Fatalf("bounds not applied: %+v", c)
	}
	if c.AllowIntrospection {
		t.Fatal("AllowIntrospection should be false")
	}
	if c.SchemaDocument == "" {
		t.Fatal("SchemaDocument lost")
	}
	if !c.EnableSubscriptions {
		t.Fatal("EnableSubscriptions should be true")
	}
	if len(c.Operations) != 2 {
		t.Fatalf("Operations: %+v", c.Operations)
	}
}

func TestParseGraphqlConfig_UnknownKeyIgnored(t *testing.T) {
	opts := withOpts(t, map[string]string{"content_type": "xml"})
	c := mustParse(t, opts)
	if c.Endpoint == "" {
		t.Fatal("Endpoint lost after unknown key")
	}
}

func TestParseGraphqlConfig_PlaintextLoopback(t *testing.T) {
	c := mustParse(t, withOpts(t, map[string]string{
		"endpoint":        "http://127.0.0.1:8080/graphql",
		"allowed_hosts":   "127.0.0.1",
		"allow_plaintext": "true",
	}))
	if !strings.HasPrefix(c.Endpoint, "http://127.0.0.1") {
		t.Fatalf("Endpoint=%q", c.Endpoint)
	}
}

func TestParseGraphqlConfig_Endpoint(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		mustReject(t, withOpts(t, nil, "endpoint"), "graphql_config_endpoint_missing")
	})
	t.Run("bad_url", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"endpoint": "::not-a-url"}), "graphql_config_endpoint_parse")
	})
	t.Run("userinfo", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"endpoint": "https://u:p@api.example.test/graphql"}), "graphql_config_endpoint_userinfo")
	})
	t.Run("scheme_ftp", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"endpoint": "ftp://api.example.test/graphql"}), "graphql_config_endpoint_scheme")
	})
	t.Run("http_without_allow_plaintext", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"endpoint": "http://api.example.test/graphql"}), "graphql_config_endpoint_insecure")
	})
	t.Run("http_with_allow_plaintext_public", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"endpoint":        "http://api.example.test/graphql",
			"allow_plaintext": "true",
		}), "graphql_config_endpoint_insecure")
	})
	t.Run("endpoint_host_not_in_allowed", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"endpoint":      "https://api.example.test/graphql",
			"allowed_hosts": "other.example.test",
		}), "graphql_config_allowed_hosts_base_missing")
	})
	t.Run("plaintext_invalid_bool", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"allow_plaintext": "maybe"}), "graphql_config_allow_plaintext_invalid_bool")
	})
}

func TestParseGraphqlConfig_AllowedHosts(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"allowed_hosts": ""}), "graphql_config_allowed_hosts_empty")
	})
	t.Run("missing", func(t *testing.T) {
		mustReject(t, withOpts(t, nil, "allowed_hosts"), "graphql_config_allowed_hosts_empty")
	})
	t.Run("invalid_entry", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"allowed_hosts": "api.example.test,https://oops"}), "graphql_config_allowed_hosts_invalid")
	})
	t.Run("wildcard_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{"allowed_hosts": "api.example.test,*.cdn.example.test"}))
		if len(c.AllowedHosts) != 2 {
			t.Fatalf("AllowedHosts=%v", c.AllowedHosts)
		}
	})
}

func TestParseGraphqlConfig_Redirects(t *testing.T) {
	t.Run("default_disabled", func(t *testing.T) {
		c := mustParse(t, baseOpts(t))
		if c.FollowRedirects {
			t.Fatal("FollowRedirects default must be false")
		}
	})
	t.Run("enabled_requires_redirect_hosts", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"follow_redirects": "true"}), "graphql_config_redirect_hosts_required")
	})
	t.Run("redirect_hosts_outside_allowed", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"follow_redirects": "true",
			"redirect_hosts":   "other.example.test",
		}), "graphql_config_redirect_hosts_outside_allowed")
	})
	t.Run("max_redirect_hops_zero", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"max_redirect_hops": "0"}), "graphql_config_max_redirect_hops_invalid")
	})
	t.Run("max_redirect_hops_excessive", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"max_redirect_hops": "100"}), "graphql_config_max_redirect_hops_invalid")
	})
	t.Run("follow_redirects_invalid_bool", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"follow_redirects": "yes"}), "graphql_config_follow_redirects_invalid_bool")
	})
}

func TestParseGraphqlConfig_ResponseCapAndStream(t *testing.T) {
	t.Run("cap_below_min", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"response_cap_bytes": "1024"}), "graphql_config_response_cap_below_min")
	})
	t.Run("cap_parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"response_cap_bytes": "abc"}), "graphql_config_response_cap_parse")
	})
	t.Run("stream_threshold_above_cap", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"response_cap_bytes":     "1048576",
			"stream_threshold_bytes": "2097152",
		}), "graphql_config_stream_threshold_above_cap")
	})
	t.Run("stream_threshold_parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"stream_threshold_bytes": "abc"}), "graphql_config_stream_threshold_parse")
	})
	t.Run("stream_threshold_below_min", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"stream_threshold_bytes": "0"}), "graphql_config_stream_threshold_below_min")
	})
}

func TestParseGraphqlConfig_TLS(t *testing.T) {
	t.Run("default_1_3", func(t *testing.T) {
		c := mustParse(t, baseOpts(t))
		if c.TLSMinVersion != tlsVersion13 {
			t.Fatal("expected default TLS 1.3")
		}
	})
	t.Run("opt_in_1_2", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{"tls_min_version": "1.2"}))
		if c.TLSMinVersion != tlsVersion12 {
			t.Fatal("expected 1.2 opt-in")
		}
	})
	t.Run("unsupported", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"tls_min_version": "1.1"}), "graphql_config_tls_min_version_unsupported")
	})
	t.Run("pin_invalid", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"tls_pin_sha256": "deadbeef"}), "graphql_config_tls_pin_invalid")
	})
	t.Run("pin_invalid_hex", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"tls_pin_sha256": strings.Repeat("g", 64)}), "graphql_config_tls_pin_invalid")
	})
	t.Run("mtls_cert_without_key", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"mtls_cert": "PEM"}), "graphql_config_mtls_key_missing")
	})
	t.Run("mtls_key_without_cert", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"mtls_key": "PEM"}), "graphql_config_mtls_cert_missing")
	})
	t.Run("mtls_pair_secret_wraps_key", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{"mtls_cert": "PEM-cert", "mtls_key": "PEM-key"}))
		if c.MTLSKey == nil || c.MTLSKey.Empty() {
			t.Fatal("MTLSKey not wrapped")
		}
		if got := string(c.MTLSKey.Bytes()); got != "PEM-key" {
			t.Fatalf("MTLSKey bytes=%q", got)
		}
	})
}

func TestParseGraphqlConfig_RateLimit(t *testing.T) {
	t.Run("negative", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"rate_limit_rps": "-1"}), "graphql_config_rate_limit_invalid")
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"rate_limit_rps": "x"}), "graphql_config_rate_limit_invalid")
	})
	t.Run("zero_disables", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{"rate_limit_rps": "0"}))
		if c.RateLimitRPS != 0 {
			t.Fatalf("zero must disable, got %d", c.RateLimitRPS)
		}
	})
}

func TestParseGraphqlConfig_Auth(t *testing.T) {
	t.Run("auth_missing", func(t *testing.T) {
		mustReject(t, withOpts(t, nil, "auth", "auth_token"), "graphql_config_auth_missing")
	})
	t.Run("unknown_kind", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "telepathic"}, "auth_token"), "graphql_config_auth_unknown")
	})
	t.Run("bearer_token_required", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "bearer"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("bearer_ok_token_in_secret", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{"auth": "bearer", "auth_token": "tk"}))
		if c.Auth.Kind != AuthBearer {
			t.Fatalf("kind=%s", c.Auth.Kind)
		}
		if c.Auth.Token == nil || c.Auth.Token.Empty() {
			t.Fatal("token not wrapped in *base.Secret")
		}
		if got := string(c.Auth.Token.Bytes()); got != "tk" {
			t.Fatalf("token bytes=%q", got)
		}
	})
	t.Run("basic_missing_password", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "basic", "auth_user": "u"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("basic_missing_user", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "basic", "auth_password": "p"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("basic_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{
			"auth":          "basic",
			"auth_user":     "u",
			"auth_password": "p",
		}, "auth_token"))
		if c.Auth.Kind != AuthBasic || c.Auth.Username != "u" {
			t.Fatalf("auth=%+v", c.Auth)
		}
		if c.Auth.Password == nil || c.Auth.Password.Empty() {
			t.Fatal("password not wrapped")
		}
	})
	t.Run("api_key_header_missing_name", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "api_key_header", "auth_token": "tk"}), "graphql_config_auth_param_missing")
	})
	t.Run("api_key_header_missing_token", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "api_key_header", "auth_header_name": "X-K"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("api_key_header_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{
			"auth":             "api_key_header",
			"auth_header_name": "X-API-Key",
			"auth_token":       "tk",
		}))
		if c.Auth.Kind != AuthAPIKeyHeader || c.Auth.HeaderName != "X-API-Key" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("api_key_query_missing_param", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "api_key_query", "auth_token": "tk"}), "graphql_config_auth_param_missing")
	})
	t.Run("api_key_query_missing_token", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "api_key_query", "auth_param_name": "k"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("api_key_query_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{
			"auth":            "api_key_query",
			"auth_param_name": "apikey",
			"auth_token":      "tk",
		}))
		if c.Auth.Kind != AuthAPIKeyQuery || c.Auth.ParamName != "apikey" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("oauth_missing_fields", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "oauth_client_credentials"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("oauth_url_insecure", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "http://api.example.test/oauth/token",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"), "graphql_config_auth_oauth_url_insecure")
	})
	t.Run("oauth_url_host_not_allowed", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "https://other.test/oauth/token",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"), "graphql_config_auth_oauth_url_host_not_allowed")
	})
	t.Run("oauth_url_parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "::nope",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"), "graphql_config_auth_oauth_url_parse")
	})
	t.Run("oauth_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "https://api.example.test/oauth/token",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"))
		if c.Auth.Kind != AuthOAuthClientCreds || c.Auth.ClientID != "c" {
			t.Fatalf("auth=%+v", c.Auth)
		}
		if c.Auth.ClientSecret == nil || c.Auth.ClientSecret.Empty() {
			t.Fatal("ClientSecret not wrapped")
		}
	})
	t.Run("sigv4_missing_field", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{
			"auth":            "sigv4",
			"auth_access_key": "a",
			"auth_secret_key": "b",
		}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("sigv4_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{
			"auth":            "sigv4",
			"auth_access_key": "a",
			"auth_secret_key": "b",
			"auth_region":     "us-east-1",
			"auth_service":    "execute-api",
		}, "auth_token"))
		if c.Auth.Kind != AuthSigV4 || c.Auth.Region != "us-east-1" || c.Auth.Service != "execute-api" {
			t.Fatalf("auth=%+v", c.Auth)
		}
		if c.Auth.SecretKey == nil || c.Auth.SecretKey.Empty() {
			t.Fatal("SecretKey not wrapped")
		}
	})
	t.Run("custom_missing_name", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"auth": "custom"}, "auth_token"), "graphql_config_auth_param_missing")
	})
	t.Run("custom_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{"auth": "custom", "auth_custom_name": "mysigner"}, "auth_token"))
		if c.Auth.Kind != AuthCustom || c.Auth.CustomName != "mysigner" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
}

func TestParseGraphqlConfig_StatementTimeout(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		c := mustParse(t, baseOpts(t))
		if c.StatementTimeout != defaultStatementTimeout {
			t.Fatalf("default=%v", c.StatementTimeout)
		}
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"statement_timeout": "five"}), "graphql_config_statement_timeout_invalid")
	})
	t.Run("non_positive", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"statement_timeout": "0s"}), "graphql_config_statement_timeout_invalid")
	})
}

func TestParseGraphqlConfig_MaxInFlight(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		c := mustParse(t, baseOpts(t))
		if c.MaxInFlight != defaultMaxInFlight {
			t.Fatalf("default=%d", c.MaxInFlight)
		}
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"max_in_flight": "ten"}), "graphql_config_max_in_flight_invalid")
	})
	t.Run("zero", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"max_in_flight": "0"}), "graphql_config_max_in_flight_invalid")
	})
	t.Run("excessive", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"max_in_flight": "9999999"}), "graphql_config_max_in_flight_invalid")
	})
}

func TestParseGraphqlConfig_DepthMax(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"depth_max": "0"}), "graphql_config_depth_max_invalid")
	})
	t.Run("excessive", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"depth_max": "1000"}), "graphql_config_depth_max_invalid")
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"depth_max": "deep"}), "graphql_config_depth_max_invalid")
	})
}

func TestParseGraphqlConfig_ComplexityMax(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"complexity_max": "0"}), "graphql_config_complexity_max_invalid")
	})
	t.Run("excessive", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"complexity_max": "999999999"}), "graphql_config_complexity_max_invalid")
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"complexity_max": "complex"}), "graphql_config_complexity_max_invalid")
	})
}

func TestParseGraphqlConfig_Introspection(t *testing.T) {
	t.Run("disabled_requires_schema_document", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"allow_introspection": "false"}), "graphql_config_schema_document_required")
	})
	t.Run("enabled_with_schema_document_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(t, map[string]string{
			"allow_introspection": "true",
			"schema_document":     "type Query { x: Int }",
		}))
		if !c.AllowIntrospection {
			t.Fatal("AllowIntrospection should be true")
		}
		if c.SchemaDocument == "" {
			t.Fatal("SchemaDocument lost")
		}
	})
	t.Run("invalid_bool", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"allow_introspection": "perhaps"}), "graphql_config_allow_introspection_invalid_bool")
	})
}

func TestParseGraphqlConfig_Subscriptions(t *testing.T) {
	t.Run("enabled_without_subscription_op", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"enable_subscriptions": "true"}), "graphql_config_subscriptions_no_op")
	})
	t.Run("enabled_with_subscription_op", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "GetUser", "document": "query GetUser{user{id}}", "kind": "query"},
			{"name": "OnUser", "document": "subscription OnUser{userAdded{id}}", "kind": "subscription"},
		})
		c := mustParse(t, withOpts(t, map[string]string{
			"enable_subscriptions": "true",
			"operations":           ops,
		}))
		if !c.EnableSubscriptions {
			t.Fatal("EnableSubscriptions should be true")
		}
	})
	t.Run("disabled_without_subscription_op_ok", func(t *testing.T) {
		c := mustParse(t, baseOpts(t))
		if c.EnableSubscriptions {
			t.Fatal("default should be false")
		}
	})
	t.Run("invalid_bool", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"enable_subscriptions": "perhaps"}), "graphql_config_enable_subscriptions_invalid_bool")
	})
}

func TestParseGraphqlConfig_OperationsRegistry(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		mustReject(t, withOpts(t, nil, "operations"), "graphql_config_operations_missing")
	})
	t.Run("empty_array", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"operations": "[]"}), "graphql_config_operations_missing")
	})
	t.Run("bad_json", func(t *testing.T) {
		mustReject(t, withOpts(t, map[string]string{"operations": "{not json"}), "graphql_config_operations_parse")
	})
	t.Run("missing_name", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"document": "query{x}", "kind": "query"},
		})
		mustReject(t, withOpts(t, map[string]string{"operations": ops}), "graphql_config_operation_name_missing")
	})
	t.Run("missing_document", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "kind": "query"},
		})
		mustReject(t, withOpts(t, map[string]string{"operations": ops}), "graphql_config_operation_document_missing")
	})
	t.Run("invalid_kind", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "document": "query{x}", "kind": "telepath"},
		})
		mustReject(t, withOpts(t, map[string]string{"operations": ops}), "graphql_config_operation_kind_invalid")
	})
	t.Run("missing_kind", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "document": "query{x}"},
		})
		mustReject(t, withOpts(t, map[string]string{"operations": ops}), "graphql_config_operation_kind_invalid")
	})
	t.Run("duplicate_name", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "document": "query{x}", "kind": "query"},
			{"name": "Q", "document": "query{y}", "kind": "query"},
		})
		mustReject(t, withOpts(t, map[string]string{"operations": ops}), "graphql_config_operation_duplicate")
	})
	t.Run("variable_missing_type", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "document": "query{x}", "kind": "query",
				"variables": map[string]any{"id": map[string]any{"required": true}}},
		})
		mustReject(t, withOpts(t, map[string]string{"operations": ops}), "graphql_config_operation_variable_type_missing")
	})
	t.Run("variable_ok", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "document": "query Q($id:Int!){x(id:$id)}", "kind": "query",
				"variables": map[string]any{"id": map[string]any{"type": "Int!", "required": true}}},
		})
		c := mustParse(t, withOpts(t, map[string]string{"operations": ops}))
		if len(c.Operations) != 1 {
			t.Fatalf("operations=%+v", c.Operations)
		}
		v, ok := c.Operations[0].Variables["id"]
		if !ok || v.Type != "Int!" || !v.Required {
			t.Fatalf("variable not preserved: %+v", c.Operations[0].Variables)
		}
	})
	t.Run("all_kinds_recognised", func(t *testing.T) {
		ops := opsJSON(t, []map[string]any{
			{"name": "Q", "document": "query Q{x}", "kind": "query"},
			{"name": "M", "document": "mutation M{y}", "kind": "mutation"},
			{"name": "S", "document": "subscription S{z}", "kind": "subscription"},
		})
		c := mustParse(t, withOpts(t, map[string]string{
			"enable_subscriptions": "true",
			"operations":           ops,
		}))
		if len(c.Operations) != 3 {
			t.Fatalf("Operations=%+v", c.Operations)
		}
	})
}
