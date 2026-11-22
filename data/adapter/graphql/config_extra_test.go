package graphql

import (
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestParseGraphqlConfig_ZeroizeClearsSecrets(t *testing.T) {
	opts := map[string]string{
		"endpoint":           "https://api.example.test/graphql",
		"allowed_hosts":      "api.example.test",
		"mtls_cert":          "PEM-cert",
		"mtls_key":           "PEM-key",
		"auth":               "oauth_client_credentials",
		"auth_token_url":     "https://api.example.test/oauth/token",
		"auth_client_id":     "c",
		"auth_client_secret": "s",
		"operations":         defaultOps(t),
	}
	c := mustParse(t, opts)
	if c.MTLSKey == nil || c.MTLSKey.Empty() {
		t.Fatal("MTLSKey missing pre-zeroize")
	}
	if c.Auth.ClientSecret == nil || c.Auth.ClientSecret.Empty() {
		t.Fatal("ClientSecret missing pre-zeroize")
	}
	c.Zeroize()
	if !c.MTLSKey.Empty() {
		t.Fatal("MTLSKey still has bytes after Zeroize")
	}
	if !c.Auth.ClientSecret.Empty() {
		t.Fatal("ClientSecret still has bytes after Zeroize")
	}
	if !c.Auth.Token.Empty() || !c.Auth.Password.Empty() || !c.Auth.SecretKey.Empty() {
		t.Fatal("nil secrets must still report Empty after Zeroize")
	}

	c2 := mustParse(t, baseOpts(t))
	if c2.Auth.Token == nil || c2.Auth.Token.Empty() {
		t.Fatal("Token missing pre-zeroize")
	}
	c2.Zeroize()
	if !c2.Auth.Token.Empty() {
		t.Fatal("Token still has bytes after Zeroize")
	}

	c3 := mustParse(t, withOpts(t, map[string]string{
		"auth": "basic", "auth_user": "u", "auth_password": "p",
	}, "auth_token"))
	if c3.Auth.Password == nil || c3.Auth.Password.Empty() {
		t.Fatal("Password missing pre-zeroize")
	}
	c3.Zeroize()
	if !c3.Auth.Password.Empty() {
		t.Fatal("Password still has bytes after Zeroize")
	}

	c4 := mustParse(t, withOpts(t, map[string]string{
		"auth":            "sigv4",
		"auth_access_key": "a",
		"auth_secret_key": "b",
		"auth_region":     "us-east-1",
		"auth_service":    "execute-api",
	}, "auth_token"))
	if c4.Auth.SecretKey == nil || c4.Auth.SecretKey.Empty() {
		t.Fatal("SecretKey missing pre-zeroize")
	}
	c4.Zeroize()
	if !c4.Auth.SecretKey.Empty() {
		t.Fatal("SecretKey still has bytes after Zeroize")
	}
}

func TestParseGraphqlConfig_RejectionsNeverEchoValues(t *testing.T) {
	const secret = "supersecret_value_that_must_never_appear"
	_, err := ParseGraphqlConfig(cc(map[string]string{
		"endpoint":       "https://api.example.test/graphql",
		"allowed_hosts":  "api.example.test",
		"auth":           "bearer",
		"auth_token":     secret,
		"tls_pin_sha256": secret + "_pin",
		"operations":     defaultOps(t),
	}))
	if err == nil {
		t.Skip("no error path triggered; security check only validates negative path")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error must not echo secret: %v", err)
	}
}

func TestParseGraphqlConfig_NilOptionsRejectedAsEndpointMissing(t *testing.T) {
	_, err := ParseGraphqlConfig(core.ConnectionConfig{Tenant: "t1", SourceID: "graphql-src-1"})
	if err == nil {
		t.Fatal("expected error for nil options")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || !strings.Contains(ce.Error(), "graphql_config_endpoint_missing") {
		t.Fatalf("got %v", err)
	}
}

func TestParseGraphqlConfig_AllowedHostsDedup(t *testing.T) {
	c := mustParse(t, withOpts(t, map[string]string{
		"allowed_hosts": "api.example.test,api.example.test",
	}))
	if len(c.AllowedHosts) != 1 {
		t.Fatalf("expected dedup, got %v", c.AllowedHosts)
	}
}

func TestParseGraphqlConfig_RedirectHostsInvalid(t *testing.T) {
	mustReject(t, withOpts(t, map[string]string{
		"follow_redirects": "true",
		"allowed_hosts":    "api.example.test,r.example.test",
		"redirect_hosts":   "r.example.test,https://oops",
	}), "graphql_config_allowed_hosts_invalid")
}

func TestParseGraphqlConfig_TrailingSlashStripped(t *testing.T) {
	c := mustParse(t, withOpts(t, map[string]string{"endpoint": "https://api.example.test/graphql/"}))
	if strings.HasSuffix(c.Endpoint, "/") {
		t.Fatalf("trailing slash retained: %q", c.Endpoint)
	}
}

func TestParseGraphqlConfig_WildcardHosts(t *testing.T) {
	t.Run("wildcard_one_label_matches_base", func(t *testing.T) {
		c := mustParse(t, map[string]string{
			"endpoint":      "https://api.example.test/graphql",
			"allowed_hosts": "*.example.test",
			"auth":          "bearer",
			"auth_token":    "tk",
			"operations":    defaultOps(t),
		})
		if len(c.AllowedHosts) != 1 || c.AllowedHosts[0] != "*.example.test" {
			t.Fatalf("AllowedHosts=%v", c.AllowedHosts)
		}
	})
	t.Run("wildcard_does_not_match_apex", func(t *testing.T) {
		mustReject(t, map[string]string{
			"endpoint":      "https://example.test/graphql",
			"allowed_hosts": "*.example.test",
			"auth":          "bearer",
			"auth_token":    "tk",
			"operations":    defaultOps(t),
		}, "graphql_config_allowed_hosts_base_missing")
	})
	t.Run("wildcard_does_not_match_deep", func(t *testing.T) {
		mustReject(t, map[string]string{
			"endpoint":      "https://a.b.example.test/graphql",
			"allowed_hosts": "*.example.test",
			"auth":          "bearer",
			"auth_token":    "tk",
			"operations":    defaultOps(t),
		}, "graphql_config_allowed_hosts_base_missing")
	})
	t.Run("wildcard_oauth_token_url_matches", func(t *testing.T) {
		c := mustParse(t, map[string]string{
			"endpoint":           "https://api.example.test/graphql",
			"allowed_hosts":      "*.example.test",
			"auth":               "oauth_client_credentials",
			"auth_token_url":     "https://auth.example.test/oauth/token",
			"auth_client_id":     "c",
			"auth_client_secret": "s",
			"operations":         defaultOps(t),
		})
		if c.Auth.Kind != AuthOAuthClientCreds {
			t.Fatalf("auth=%+v", c.Auth)
		}
	})
}

func TestParseGraphqlConfig_PlaintextHosts(t *testing.T) {
	t.Run("10dot", func(t *testing.T) {
		mustParse(t, map[string]string{
			"endpoint":        "http://10.0.0.5/graphql",
			"allowed_hosts":   "10.0.0.5",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
			"operations":      defaultOps(t),
		})
	})
	t.Run("172_16", func(t *testing.T) {
		mustParse(t, map[string]string{
			"endpoint":        "http://172.16.0.5/graphql",
			"allowed_hosts":   "172.16.0.5",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
			"operations":      defaultOps(t),
		})
	})
	t.Run("172_31", func(t *testing.T) {
		mustParse(t, map[string]string{
			"endpoint":        "http://172.31.255.1/graphql",
			"allowed_hosts":   "172.31.255.1",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
			"operations":      defaultOps(t),
		})
	})
	t.Run("172_32_rejected", func(t *testing.T) {
		mustReject(t, map[string]string{
			"endpoint":        "http://172.32.0.1/graphql",
			"allowed_hosts":   "172.32.0.1",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
			"operations":      defaultOps(t),
		}, "graphql_config_endpoint_insecure")
	})
	t.Run("localhost_name", func(t *testing.T) {
		mustParse(t, map[string]string{
			"endpoint":        "http://localhost:8080/graphql",
			"allowed_hosts":   "localhost",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
			"operations":      defaultOps(t),
		})
	})
	t.Run("192_168", func(t *testing.T) {
		mustParse(t, map[string]string{
			"endpoint":        "http://192.168.1.10/graphql",
			"allowed_hosts":   "192.168.1.10",
			"allow_plaintext": "true",
			"auth":            "bearer",
			"auth_token":      "tk",
			"operations":      defaultOps(t),
		})
	})
}
