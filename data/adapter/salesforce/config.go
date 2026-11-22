package salesforce

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Salesforce meters per-org daily limits, not RPS; this only shapes bursts.
const defaultRateLimitRPS = 25

type SalesforceConfig struct {
	InstanceURL    string // e.g. https://acme.my.salesforce.com (no trailing slash)
	APIVersion     string // e.g. v59.0
	SObject        string // the SObject this source introspects (optional)
	AllowedHosts   []string
	AllowPlaintext bool
	RateLimitRPS   int
}

func ParseSalesforceConfig(cfg core.ConnectionConfig) (SalesforceConfig, error) {
	opt := cfg.Options
	instance := strings.TrimSpace(opt["instance_url"])
	if instance == "" {
		return SalesforceConfig{}, core.New(core.INVALID_QUERY, "salesforce_config_instance_url_required")
	}
	u, err := url.Parse(instance)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return SalesforceConfig{}, core.New(core.INVALID_QUERY, "salesforce_config_instance_url_invalid")
	}
	// Bearer-carrying source: plaintext only on explicit opt-in, never inferred from the scheme.
	allowPlaintext := strings.TrimSpace(opt["allow_plaintext"]) == "true"
	if u.Scheme == "http" && !allowPlaintext {
		return SalesforceConfig{}, core.New(core.INVALID_QUERY, "salesforce_config_instance_url_must_be_https")
	}

	out := SalesforceConfig{
		InstanceURL:    strings.TrimRight(instance, "/"),
		APIVersion:     defaultAPIVersion,
		SObject:        strings.TrimSpace(opt["sobject"]),
		AllowPlaintext: allowPlaintext,
		RateLimitRPS:   defaultRateLimitRPS,
	}
	if v := strings.TrimSpace(opt["api_version"]); v != "" {
		out.APIVersion = v
	}
	if v := strings.TrimSpace(opt["allowed_hosts"]); v != "" {
		out.AllowedHosts = splitCSV(v)
	} else {
		out.AllowedHosts = []string{u.Hostname()}
	}
	if v := strings.TrimSpace(opt["rate_limit_rps"]); v != "" {
		if n, perr := strconv.Atoi(v); perr == nil && n > 0 {
			out.RateLimitRPS = n
		}
	}
	return out, nil
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
