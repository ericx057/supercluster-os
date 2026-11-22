package rest

import (
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func cc(opts map[string]string) core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:   "t1",
		SourceID: "rest-src-1",
		Options:  opts,
	}
}

func baseOpts() map[string]string {
	return map[string]string{
		"base_url":      "https://api.example.test/v1",
		"allowed_hosts": "api.example.test",
		"auth":          "bearer",
		"auth_token":    "tk_dummy",
	}
}

func withOpts(extra map[string]string, omit ...string) map[string]string {
	o := baseOpts()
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
	_, err := ParseRestConfig(cc(opts))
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

func mustParse(t *testing.T, opts map[string]string) RestConfig {
	t.Helper()
	c, err := ParseRestConfig(cc(opts))
	if err != nil {
		t.Fatalf("ParseRestConfig: %v", err)
	}
	return c
}

func TestParseRestConfig_Minimal_OK(t *testing.T) {
	c := mustParse(t, baseOpts())
	if c.BaseURL == "" {
		t.Fatal("BaseURL empty")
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
	if c.ContentType != ContentTypeJSON {
		t.Fatalf("ContentType default = %s, want %s", c.ContentType, ContentTypeJSON)
	}
	if c.MaxRedirectHops != defaultMaxRedirectHops {
		t.Fatalf("MaxRedirectHops default = %d, want %d", c.MaxRedirectHops, defaultMaxRedirectHops)
	}
}

func TestParseRestConfig_BaseURL(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		mustReject(t, withOpts(nil, "base_url"), "rest_config_base_url_missing")
	})
	t.Run("not_https_by_default", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"base_url": "http://api.example.test/"}), "rest_config_base_url_insecure")
	})
	t.Run("plaintext_allowed_for_loopback", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"base_url":        "http://127.0.0.1:8080/",
			"allowed_hosts":   "127.0.0.1",
			"allow_plaintext": "true",
		}))
		if !strings.HasPrefix(c.BaseURL, "http://127.0.0.1") {
			t.Fatalf("BaseURL=%q", c.BaseURL)
		}
	})
	t.Run("plaintext_rejected_for_public_host", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"base_url":        "http://api.example.test/",
			"allow_plaintext": "true",
		}), "rest_config_base_url_insecure")
	})
	t.Run("strips_trailing_slash", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"base_url": "https://api.example.test/v1/"}))
		if strings.HasSuffix(c.BaseURL, "/") {
			t.Fatalf("BaseURL retained trailing slash: %q", c.BaseURL)
		}
	})
	t.Run("scheme_unsupported_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"base_url": "ftp://api.example.test/"}), "rest_config_base_url_scheme")
	})
	t.Run("malformed_url_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"base_url": "::not-a-url"}), "rest_config_base_url_parse")
	})
	t.Run("base_url_with_userinfo_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"base_url": "https://user:pass@api.example.test/"}), "rest_config_base_url_userinfo")
	})
}

func TestParseRestConfig_AllowedHosts(t *testing.T) {
	t.Run("empty_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"allowed_hosts": ""}), "rest_config_allowed_hosts_empty")
	})
	t.Run("missing_rejected", func(t *testing.T) {
		mustReject(t, withOpts(nil, "allowed_hosts"), "rest_config_allowed_hosts_empty")
	})
	t.Run("base_host_present_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"allowed_hosts": "api.example.test,cdn.example.test"}))
		if len(c.AllowedHosts) != 2 {
			t.Fatalf("AllowedHosts=%v", c.AllowedHosts)
		}
	})
	t.Run("base_host_missing_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"base_url":      "https://api.example.test/",
			"allowed_hosts": "cdn.example.test",
		}), "rest_config_allowed_hosts_base_missing")
	})
	t.Run("deduplicated", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"allowed_hosts": "api.example.test,api.example.test"}))
		if len(c.AllowedHosts) != 1 {
			t.Fatalf("expected dedup; got %v", c.AllowedHosts)
		}
	})
	t.Run("lowercased", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"allowed_hosts": "API.Example.Test"}))
		if c.AllowedHosts[0] != "api.example.test" {
			t.Fatalf("expected lowercased, got %v", c.AllowedHosts)
		}
	})
	t.Run("rejects_port", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"allowed_hosts": "api.example.test:443"}), "rest_config_allowed_hosts_invalid")
	})
	t.Run("rejects_scheme", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"allowed_hosts": "https://api.example.test"}), "rest_config_allowed_hosts_invalid")
	})
	t.Run("rejects_leading_dot", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"allowed_hosts": ".example.test"}), "rest_config_allowed_hosts_invalid")
	})
	t.Run("accepts_wildcard", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"allowed_hosts": "api.example.test,*.cdn.example.test"}))
		if len(c.AllowedHosts) != 2 {
			t.Fatalf("AllowedHosts=%v", c.AllowedHosts)
		}
	})
	t.Run("rejects_bare_wildcard", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"allowed_hosts": "api.example.test,*"}), "rest_config_allowed_hosts_invalid")
	})
	t.Run("rejects_trailing_dot_or_whitespace_only_entries", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"allowed_hosts": "api.example.test., "}))
		if len(c.AllowedHosts) != 1 || c.AllowedHosts[0] != "api.example.test" {
			t.Fatalf("expected canonical lone host, got %v", c.AllowedHosts)
		}
	})
}

func TestParseRestConfig_Redirects(t *testing.T) {
	t.Run("default_disabled", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.FollowRedirects {
			t.Fatal("FollowRedirects default must be false")
		}
	})
	t.Run("enabled_requires_redirect_hosts", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"follow_redirects": "true"}), "rest_config_redirect_hosts_required")
	})
	t.Run("enabled_with_subset_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"follow_redirects": "true",
			"allowed_hosts":    "api.example.test,r.example.test",
			"redirect_hosts":   "r.example.test",
		}))
		if !c.FollowRedirects {
			t.Fatal("FollowRedirects=false")
		}
	})
	t.Run("not_subset_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"follow_redirects": "true",
			"redirect_hosts":   "other.example.test",
		}), "rest_config_redirect_hosts_outside_allowed")
	})
	t.Run("max_hops_default", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.MaxRedirectHops != defaultMaxRedirectHops {
			t.Fatalf("MaxRedirectHops=%d", c.MaxRedirectHops)
		}
	})
	t.Run("max_hops_zero_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"max_redirect_hops": "0"}), "rest_config_max_redirect_hops_invalid")
	})
	t.Run("max_hops_excessive_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"max_redirect_hops": "100"}), "rest_config_max_redirect_hops_invalid")
	})
	t.Run("follow_redirects_invalid_bool", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"follow_redirects": "yes"}), "rest_config_follow_redirects_invalid_bool")
	})
}

func TestParseRestConfig_ResponseCapAndStream(t *testing.T) {
	t.Run("default_cap_10mib", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.ResponseCapBytes != defaultResponseCap {
			t.Fatalf("default=%d", c.ResponseCapBytes)
		}
	})
	t.Run("cap_below_min_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"response_cap_bytes": "1024"}), "rest_config_response_cap_below_min")
	})
	t.Run("cap_parse_error", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"response_cap_bytes": "abc"}), "rest_config_response_cap_parse")
	})
	t.Run("default_stream_threshold_1mib", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.StreamThresholdBytes != defaultStreamThreshold {
			t.Fatalf("default=%d", c.StreamThresholdBytes)
		}
	})
	t.Run("stream_threshold_above_cap_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"response_cap_bytes":     "1048576",
			"stream_threshold_bytes": "2097152",
		}), "rest_config_stream_threshold_above_cap")
	})
	t.Run("stream_threshold_parse_error", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"stream_threshold_bytes": "abc"}), "rest_config_stream_threshold_parse")
	})
}

func TestParseRestConfig_TLS(t *testing.T) {
	t.Run("default_min_1_3", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.TLSMinVersion != tlsVersion13 {
			t.Fatal("expected default TLS 1.3")
		}
	})
	t.Run("opt_in_1_2", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"tls_min_version": "1.2"}))
		if c.TLSMinVersion != tlsVersion12 {
			t.Fatal("expected 1.2 opt-in")
		}
	})
	t.Run("1_1_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"tls_min_version": "1.1"}), "rest_config_tls_min_version_unsupported")
	})
	t.Run("garbage_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"tls_min_version": "x"}), "rest_config_tls_min_version_unsupported")
	})
	t.Run("pin_sha256_ok", func(t *testing.T) {
		pin := strings.Repeat("a", 64)
		c := mustParse(t, withOpts(map[string]string{"tls_pin_sha256": pin}))
		if c.TLSPinSHA256 != pin {
			t.Fatalf("pin=%q", c.TLSPinSHA256)
		}
	})
	t.Run("pin_invalid_len", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"tls_pin_sha256": "deadbeef"}), "rest_config_tls_pin_invalid")
	})
	t.Run("pin_invalid_hex", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"tls_pin_sha256": strings.Repeat("g", 64)}), "rest_config_tls_pin_invalid")
	})
	t.Run("mtls_cert_without_key", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"mtls_cert": "PEM..."}), "rest_config_mtls_key_missing")
	})
	t.Run("mtls_key_without_cert", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"mtls_key": "PEM..."}), "rest_config_mtls_cert_missing")
	})
	t.Run("mtls_pair_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"mtls_cert": "PEM-cert", "mtls_key": "PEM-key"}))
		if c.MTLSCert == "" || c.MTLSKey.Empty() {
			t.Fatal("mTLS pair lost")
		}
	})
}

func TestParseRestConfig_RateLimit(t *testing.T) {
	t.Run("default_rps", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.RateLimitRPS != defaultRateLimitRPS {
			t.Fatalf("default=%d", c.RateLimitRPS)
		}
	})
	t.Run("negative_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"rate_limit_rps": "-1"}), "rest_config_rate_limit_invalid")
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"rate_limit_rps": "x"}), "rest_config_rate_limit_invalid")
	})
	t.Run("zero_disables", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"rate_limit_rps": "0"}))
		if c.RateLimitRPS != 0 {
			t.Fatalf("zero must disable, got %d", c.RateLimitRPS)
		}
	})
}

func TestParseRestConfig_Auth(t *testing.T) {
	t.Run("missing_auth_rejected", func(t *testing.T) {
		mustReject(t, withOpts(nil, "auth", "auth_token"), "rest_config_auth_missing")
	})
	t.Run("bearer_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"auth": "bearer", "auth_token": "tk"}))
		if c.Auth.Kind != AuthBearer {
			t.Fatal("auth.kind!=bearer")
		}
	})
	t.Run("bearer_token_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"auth": "bearer"}, "auth_token"), "rest_config_auth_param_missing")
	})
	t.Run("basic_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"auth":          "basic",
			"auth_user":     "u",
			"auth_password": "p",
		}, "auth_token"))
		if c.Auth.Kind != AuthBasic {
			t.Fatal("auth.kind!=basic")
		}
	})
	t.Run("basic_user_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"auth":          "basic",
			"auth_password": "p",
		}, "auth_token"), "rest_config_auth_param_missing")
	})
	t.Run("api_key_header_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"auth":             "api_key_header",
			"auth_header_name": "X-API-Key",
			"auth_token":       "tk",
		}))
		if c.Auth.Kind != AuthAPIKeyHeader || c.Auth.HeaderName != "X-API-Key" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("api_key_header_name_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"auth": "api_key_header", "auth_token": "tk"}), "rest_config_auth_param_missing")
	})
	t.Run("api_key_query_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"auth":            "api_key_query",
			"auth_param_name": "apikey",
			"auth_token":      "tk",
		}))
		if c.Auth.Kind != AuthAPIKeyQuery || c.Auth.ParamName != "apikey" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("oauth_token_url_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"), "rest_config_auth_param_missing")
	})
	t.Run("oauth_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "https://api.example.test/oauth/token",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"))
		if c.Auth.Kind != AuthOAuthClientCreds {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("oauth_token_url_https_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "http://api.example.test/oauth/token",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
		}, "auth_token"), "rest_config_auth_oauth_url_insecure")
	})
	t.Run("sigv4_region_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"auth": "sigv4", "auth_access_key": "a", "auth_secret_key": "b"}, "auth_token"), "rest_config_auth_param_missing")
	})
	t.Run("sigv4_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{
			"auth":            "sigv4",
			"auth_access_key": "a",
			"auth_secret_key": "b",
			"auth_region":     "us-east-1",
			"auth_service":    "execute-api",
		}, "auth_token"))
		if c.Auth.Kind != AuthSigV4 || c.Auth.Region != "us-east-1" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("custom_name_required", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"auth": "custom"}, "auth_token"), "rest_config_auth_param_missing")
	})
	t.Run("custom_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"auth": "custom", "auth_custom_name": "myigner"}, "auth_token"))
		if c.Auth.Kind != AuthCustom || c.Auth.CustomName == "" {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
	t.Run("unknown_kind_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"auth": "telepathic"}, "auth_token"), "rest_config_auth_unknown")
	})
}

func TestParseRestConfig_ContentType(t *testing.T) {
	t.Run("default_json", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.ContentType != ContentTypeJSON {
			t.Fatalf("default=%s", c.ContentType)
		}
	})
	t.Run("xml_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"content_type": "xml"}))
		if c.ContentType != ContentTypeXML {
			t.Fatal("xml not set")
		}
	})
	t.Run("form_ok", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"content_type": "form"}))
		if c.ContentType != ContentTypeForm {
			t.Fatal("form not set")
		}
	})
	t.Run("unknown_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"content_type": "yaml"}), "rest_config_content_type_unknown")
	})
}

func TestParseRestConfig_OpenAPIURL(t *testing.T) {
	t.Run("optional", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.OpenAPIURL != "" {
			t.Fatal("OpenAPIURL must default empty")
		}
	})
	t.Run("https_ok_if_host_in_allowlist", func(t *testing.T) {
		c := mustParse(t, withOpts(map[string]string{"openapi_url": "https://api.example.test/openapi.json"}))
		if c.OpenAPIURL == "" {
			t.Fatal("OpenAPIURL lost")
		}
	})
	t.Run("non_https_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"openapi_url": "http://api.example.test/openapi.json"}), "rest_config_openapi_url_insecure")
	})
	t.Run("host_outside_allowlist_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"openapi_url": "https://other.test/openapi.json"}), "rest_config_openapi_url_host_not_allowed")
	})
	t.Run("malformed_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"openapi_url": "::not-url"}), "rest_config_openapi_url_parse")
	})
}

func TestParseRestConfig_StatementTimeout(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.StatementTimeout != defaultStatementTimeout {
			t.Fatalf("default=%v", c.StatementTimeout)
		}
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"statement_timeout": "five"}), "rest_config_statement_timeout_invalid")
	})
	t.Run("non_positive_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"statement_timeout": "0s"}), "rest_config_statement_timeout_invalid")
	})
}

func TestParseRestConfig_MaxInFlight(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		c := mustParse(t, baseOpts())
		if c.MaxInFlight != defaultMaxInFlight {
			t.Fatalf("default=%d", c.MaxInFlight)
		}
	})
	t.Run("parse_error", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"max_in_flight": "ten"}), "rest_config_max_in_flight_invalid")
	})
	t.Run("non_positive_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"max_in_flight": "0"}), "rest_config_max_in_flight_invalid")
	})
	t.Run("excessive_rejected", func(t *testing.T) {
		mustReject(t, withOpts(map[string]string{"max_in_flight": "9999999"}), "rest_config_max_in_flight_invalid")
	})
}

func TestParseRestConfig_NoEchoOfOffendingValue(t *testing.T) {
	const secret = "supersecret_value_that_must_never_appear"
	_, err := ParseRestConfig(cc(map[string]string{
		"base_url":       "https://api.example.test",
		"allowed_hosts":  "api.example.test",
		"auth":           "bearer",
		"auth_token":     secret,
		"tls_pin_sha256": secret + "_pin",
	}))
	if err == nil {
		t.Skip("no error path triggered; security check only validates negative path")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error must not echo secret: %v", err)
	}
}

func TestParseRestConfig_PlaintextInvalidBool(t *testing.T) {
	mustReject(t, withOpts(map[string]string{"allow_plaintext": "maybe"}), "rest_config_allow_plaintext_invalid_bool")
}

func TestParseRestConfig_PlaintextHosts(t *testing.T) {
	t.Run("plaintext_with_10dot", func(t *testing.T) {
		mustParse(t, map[string]string{
			"base_url":        "http://10.0.0.5/",
			"allowed_hosts":   "10.0.0.5",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
		})
	})
	t.Run("plaintext_with_172_16", func(t *testing.T) {
		mustParse(t, map[string]string{
			"base_url":        "http://172.16.0.5/",
			"allowed_hosts":   "172.16.0.5",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
		})
	})
	t.Run("plaintext_with_172_31", func(t *testing.T) {
		mustParse(t, map[string]string{
			"base_url":        "http://172.31.255.1/",
			"allowed_hosts":   "172.31.255.1",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
		})
	})
	t.Run("plaintext_with_172_32_rejected", func(t *testing.T) {
		mustReject(t, map[string]string{
			"base_url":        "http://172.32.0.1/",
			"allowed_hosts":   "172.32.0.1",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
		}, "rest_config_base_url_insecure")
	})
	t.Run("plaintext_with_localhost_name", func(t *testing.T) {
		mustParse(t, map[string]string{
			"base_url":        "http://localhost:8080/",
			"allowed_hosts":   "localhost",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
		})
	})
	t.Run("plaintext_with_192_168", func(t *testing.T) {
		mustParse(t, map[string]string{
			"base_url":        "http://192.168.1.10/",
			"allowed_hosts":   "192.168.1.10",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
		})
	})
}

func TestParseRestConfig_WildcardMatching(t *testing.T) {
	t.Run("wildcard_one_label_match", func(t *testing.T) {
		c := mustParse(t, map[string]string{
			"base_url":      "https://api.example.test/v1",
			"allowed_hosts": "*.example.test",
			"auth":          "bearer",
			"auth_token":    "tk",
		})
		if len(c.AllowedHosts) != 1 {
			t.Fatalf("hosts=%v", c.AllowedHosts)
		}
	})
	t.Run("wildcard_multi_label_no_match_base", func(t *testing.T) {
		mustReject(t, map[string]string{
			"base_url":      "https://example.test/",
			"allowed_hosts": "*.example.test",
			"auth":          "bearer",
			"auth_token":    "tk",
		}, "rest_config_allowed_hosts_base_missing")
	})
	t.Run("wildcard_multi_label_no_match_deep", func(t *testing.T) {
		mustReject(t, map[string]string{
			"base_url":      "https://a.b.example.test/",
			"allowed_hosts": "*.example.test",
			"auth":          "bearer",
			"auth_token":    "tk",
		}, "rest_config_allowed_hosts_base_missing")
	})
}

func TestParseRestConfig_MaxRedirectHopsParseError(t *testing.T) {
	mustReject(t, withOpts(map[string]string{"max_redirect_hops": "abc"}), "rest_config_max_redirect_hops_invalid")
}

func TestParseRestConfig_StreamThresholdBelowMin(t *testing.T) {
	mustReject(t, withOpts(map[string]string{"stream_threshold_bytes": "0"}), "rest_config_stream_threshold_below_min")
}
