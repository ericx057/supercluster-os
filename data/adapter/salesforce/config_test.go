package salesforce

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestParseConfig_RejectsMissingInstanceURL(t *testing.T) {
	_, err := ParseSalesforceConfig(core.ConnectionConfig{Tenant: "t", SourceID: "s", Options: map[string]string{}})
	if errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestParseConfig_RejectsMalformedURL(t *testing.T) {
	_, err := ParseSalesforceConfig(core.ConnectionConfig{Options: map[string]string{"instance_url": "://nope"}})
	if errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestParseConfig_Defaults(t *testing.T) {
	c, err := ParseSalesforceConfig(core.ConnectionConfig{Options: map[string]string{"instance_url": "https://acme.my.salesforce.com/"}})
	if err != nil {
		t.Fatal(err)
	}
	if c.APIVersion != defaultAPIVersion {
		t.Fatalf("api=%q", c.APIVersion)
	}
	if len(c.AllowedHosts) != 1 || c.AllowedHosts[0] != "acme.my.salesforce.com" {
		t.Fatalf("hosts=%v", c.AllowedHosts)
	}
	if c.InstanceURL != "https://acme.my.salesforce.com" {
		t.Fatalf("instance=%q (trailing slash should be trimmed)", c.InstanceURL)
	}
	if c.RateLimitRPS <= 0 {
		t.Fatal("rate limit default should be positive")
	}
	if c.AllowPlaintext {
		t.Fatal("https instance must not allow plaintext")
	}
}

func TestParseConfig_RejectsHTTPWithoutOptIn(t *testing.T) {
	_, err := ParseSalesforceConfig(core.ConnectionConfig{
		Options: map[string]string{"instance_url": "http://acme.my.salesforce.com"},
	})
	if err == nil {
		t.Fatal("expected http:// instance_url to be rejected without allow_plaintext")
	}
}

func TestParseConfig_AllowsHTTPWithExplicitOptIn(t *testing.T) {
	cfg, err := ParseSalesforceConfig(core.ConnectionConfig{
		Options: map[string]string{
			"instance_url":    "http://localhost:8080",
			"allow_plaintext": "true",
		},
	})
	if err != nil {
		t.Fatalf("expected explicit opt-in to be accepted: %v", err)
	}
	if !cfg.AllowPlaintext {
		t.Fatal("AllowPlaintext must be true under explicit opt-in")
	}
}

func TestParseConfig_HTTPSDefaultUnchanged(t *testing.T) {
	cfg, err := ParseSalesforceConfig(core.ConnectionConfig{
		Options: map[string]string{"instance_url": "https://acme.my.salesforce.com"},
	})
	if err != nil || cfg.AllowPlaintext {
		t.Fatalf("https must parse with AllowPlaintext=false, got err=%v plaintext=%v", err, cfg.AllowPlaintext)
	}
}

func TestParseConfig_Overrides(t *testing.T) {
	c, err := ParseSalesforceConfig(core.ConnectionConfig{Options: map[string]string{
		"instance_url":   "https://acme.my.salesforce.com",
		"api_version":    "v60.0",
		"allowed_hosts":  "acme.my.salesforce.com, cdn.salesforce.com",
		"rate_limit_rps": "50",
		"sobject":        "Account",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if c.APIVersion != "v60.0" {
		t.Fatalf("api=%q", c.APIVersion)
	}
	if len(c.AllowedHosts) != 2 {
		t.Fatalf("hosts=%v", c.AllowedHosts)
	}
	if c.RateLimitRPS != 50 {
		t.Fatalf("rps=%d", c.RateLimitRPS)
	}
	if c.SObject != "Account" {
		t.Fatalf("sobject=%q", c.SObject)
	}
}
