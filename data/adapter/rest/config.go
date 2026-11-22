// Every rejection returns INVALID_QUERY with a token rest_config_<rule>; the offending value
// is never echoed.

package rest

import (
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

type ContentType string

const (
	ContentTypeJSON ContentType = "json"
	ContentTypeXML  ContentType = "xml"
	ContentTypeForm ContentType = "form"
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

// AuthSpec: call Zeroize at shutdown to wipe the secret buffers.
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

const (
	defaultResponseCap      int64 = 10 << 20
	minResponseCap          int64 = 4 << 10
	defaultStreamThreshold  int64 = 1 << 20
	defaultRateLimitRPS     int   = 50
	defaultMaxRedirectHops  int   = 3
	maxMaxRedirectHops      int   = 10
	defaultStatementTimeout       = 30 * time.Second
	defaultMaxInFlight            = 1000
	maxAllowedInFlight      int   = 1_000_000
)

// hostEntryRE accepts a hostname or one leading-label wildcard; no userinfo, scheme, port or trailing dot.
var hostEntryRE = regexp.MustCompile(`^(?:\*\.)?[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$`)

// 172.16.0.0/12 spans second octets 16 through 31.
const (
	rfc1918Private172SecondOctetMin = 16
	rfc1918Private172SecondOctetMax = 31
)

var pinSHA256RE = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

type RestConfig struct {
	BaseURL              string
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
	ContentType          ContentType
	OpenAPIURL           string
	StatementTimeout     time.Duration
	MaxInFlight          int
}

// Zeroize should be called at adapter Close.
func (c *RestConfig) Zeroize() {
	c.Auth.Zeroize()
	c.MTLSKey.Zeroize()
}

func ParseRestConfig(cfg core.ConnectionConfig) (RestConfig, error) {
	opts := cfg.Options
	if opts == nil {
		opts = map[string]string{}
	}
	var out RestConfig

	rawBaseURL := strings.TrimSpace(opts["base_url"])
	if rawBaseURL == "" {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_base_url_missing")
	}
	u, err := url.Parse(rawBaseURL)
	if err != nil || u.Host == "" {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_base_url_parse")
	}
	if u.User != nil {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_base_url_userinfo")
	}
	switch u.Scheme {
	case "https":
	case "http":
	default:
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_base_url_scheme")
	}

	allowPlaintext, err := parseBool(opts, "allow_plaintext", false, "rest_config_allow_plaintext_invalid_bool")
	if err != nil {
		return RestConfig{}, err
	}
	out.AllowPlaintext = allowPlaintext
	if u.Scheme == "http" && !plaintextHostAllowed(u.Hostname(), allowPlaintext) {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_base_url_insecure")
	}
	out.BaseURL = canonicalBaseURL(u)

	hosts, herr := parseHostList(opts["allowed_hosts"])
	if herr != nil {
		return RestConfig{}, herr
	}
	if len(hosts) == 0 {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_allowed_hosts_empty")
	}
	out.AllowedHosts = hosts
	if !hostInList(u.Hostname(), hosts) {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_allowed_hosts_base_missing")
	}

	followRedirects, err := parseBool(opts, "follow_redirects", false, "rest_config_follow_redirects_invalid_bool")
	if err != nil {
		return RestConfig{}, err
	}
	out.FollowRedirects = followRedirects
	if followRedirects {
		redirectHosts, rerr := parseHostList(opts["redirect_hosts"])
		if rerr != nil {
			return RestConfig{}, rerr
		}
		if len(redirectHosts) == 0 {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_redirect_hosts_required")
		}
		for _, h := range redirectHosts {
			if !hostInList(h, hosts) {
				return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_redirect_hosts_outside_allowed")
			}
		}
		out.RedirectHosts = redirectHosts
	}
	hops, err := parseInt(opts, "max_redirect_hops", defaultMaxRedirectHops, 1, maxMaxRedirectHops, "rest_config_max_redirect_hops_invalid")
	if err != nil {
		return RestConfig{}, err
	}
	out.MaxRedirectHops = hops

	responseCap, err := parseInt64(opts, "response_cap_bytes", defaultResponseCap, minResponseCap, "rest_config_response_cap_parse", "rest_config_response_cap_below_min")
	if err != nil {
		return RestConfig{}, err
	}
	out.ResponseCapBytes = responseCap
	streamThreshold, err := parseInt64(opts, "stream_threshold_bytes", defaultStreamThreshold, 1, "rest_config_stream_threshold_parse", "rest_config_stream_threshold_below_min")
	if err != nil {
		return RestConfig{}, err
	}
	if streamThreshold > responseCap {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_stream_threshold_above_cap")
	}
	out.StreamThresholdBytes = streamThreshold

	switch v := strings.TrimSpace(opts["tls_min_version"]); v {
	case "", "1.3":
		out.TLSMinVersion = tlsVersion13
	case "1.2":
		out.TLSMinVersion = tlsVersion12
	default:
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_tls_min_version_unsupported")
	}
	if pin := strings.TrimSpace(opts["tls_pin_sha256"]); pin != "" {
		if !pinSHA256RE.MatchString(pin) {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_tls_pin_invalid")
		}
		out.TLSPinSHA256 = pin
	}
	mtlsCert := opts["mtls_cert"]
	mtlsKey := opts["mtls_key"]
	if mtlsCert != "" && mtlsKey == "" {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_mtls_key_missing")
	}
	if mtlsKey != "" && mtlsCert == "" {
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_mtls_cert_missing")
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
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_rate_limit_invalid")
		}
		out.RateLimitRPS = n
	}

	authSpec, aerr := parseAuth(opts, hosts)
	if aerr != nil {
		return RestConfig{}, aerr
	}
	out.Auth = authSpec

	switch ct := opts["content_type"]; ct {
	case "", string(ContentTypeJSON):
		out.ContentType = ContentTypeJSON
	case string(ContentTypeXML):
		out.ContentType = ContentTypeXML
	case string(ContentTypeForm):
		out.ContentType = ContentTypeForm
	default:
		return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_content_type_unknown")
	}

	if raw := strings.TrimSpace(opts["openapi_url"]); raw != "" {
		openAPIURL, perr := url.Parse(raw)
		if perr != nil || openAPIURL.Host == "" {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_openapi_url_parse")
		}
		if openAPIURL.Scheme != "https" {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_openapi_url_insecure")
		}
		if !hostInList(openAPIURL.Hostname(), hosts) {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_openapi_url_host_not_allowed")
		}
		out.OpenAPIURL = raw
	}

	if s := opts["statement_timeout"]; s == "" {
		out.StatementTimeout = defaultStatementTimeout
	} else {
		d, perr := time.ParseDuration(s)
		if perr != nil || d <= 0 {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_statement_timeout_invalid")
		}
		out.StatementTimeout = d
	}

	if s := opts["max_in_flight"]; s == "" {
		out.MaxInFlight = defaultMaxInFlight
	} else {
		n, perr := strconv.Atoi(s)
		if perr != nil || n <= 0 || n >= maxAllowedInFlight {
			return RestConfig{}, core.New(core.INVALID_QUERY, "rest_config_max_in_flight_invalid")
		}
		out.MaxInFlight = n
	}

	return out, nil
}

func canonicalBaseURL(u *url.URL) string {
	s := u.String()
	if strings.HasSuffix(s, "/") && len(s) > len(u.Scheme+"://") {
		s = strings.TrimRight(s, "/")
	}
	return s
}

// plaintextHostAllowed permits http:// only for loopback or RFC-1918
// addresses, and only when the operator opted in.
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
	if strings.HasPrefix(h, "172.") {
		parts := strings.SplitN(h, ".", 4)
		if len(parts) >= 2 {
			if n, err := strconv.Atoi(parts[1]); err == nil && n >= rfc1918Private172SecondOctetMin && n <= rfc1918Private172SecondOctetMax {
				return true
			}
		}
	}
	return false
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

func parseInt64(opts map[string]string, key string, def, minValue int64, parseTok, minTok string) (int64, error) {
	s, ok := opts[key]
	if !ok || s == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, core.New(core.INVALID_QUERY, parseTok)
	}
	if n < minValue {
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
			return nil, core.New(core.INVALID_QUERY, "rest_config_allowed_hosts_invalid")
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

// The OAuth token URL is constrained to the AllowList at parse time.
func parseAuth(opts map[string]string, allowed []string) (AuthSpec, error) {
	kind := AuthKind(strings.TrimSpace(opts["auth"]))
	if kind == "" {
		return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_missing")
	}
	a := AuthSpec{Kind: kind}
	switch kind {
	case AuthBearer:
		token := opts["auth_token"]
		if token == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		a.Token = base.NewSecret(token)
	case AuthBasic:
		user := opts["auth_user"]
		password := opts["auth_password"]
		if user == "" || password == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		a.Username = user
		a.Password = base.NewSecret(password)
	case AuthAPIKeyHeader:
		headerName := opts["auth_header_name"]
		token := opts["auth_token"]
		if headerName == "" || token == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		a.HeaderName = headerName
		a.Token = base.NewSecret(token)
	case AuthAPIKeyQuery:
		paramName := opts["auth_param_name"]
		token := opts["auth_token"]
		if paramName == "" || token == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		a.ParamName = paramName
		a.Token = base.NewSecret(token)
	case AuthOAuthClientCreds:
		tokenURL := strings.TrimSpace(opts["auth_token_url"])
		clientID := opts["auth_client_id"]
		clientSecret := opts["auth_client_secret"]
		if tokenURL == "" || clientID == "" || clientSecret == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		parsedTokenURL, perr := url.Parse(tokenURL)
		if perr != nil || parsedTokenURL.Host == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_oauth_url_parse")
		}
		if parsedTokenURL.Scheme != "https" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_oauth_url_insecure")
		}
		if !hostInList(parsedTokenURL.Hostname(), allowed) {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_oauth_url_host_not_allowed")
		}
		a.TokenURL = tokenURL
		a.ClientID = clientID
		a.ClientSecret = base.NewSecret(clientSecret)
	case AuthSigV4:
		accessKey := opts["auth_access_key"]
		secretKey := opts["auth_secret_key"]
		region := opts["auth_region"]
		service := opts["auth_service"]
		if accessKey == "" || secretKey == "" || region == "" || service == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		a.AccessKey = accessKey
		a.SecretKey = base.NewSecret(secretKey)
		a.Region = region
		a.Service = service
	case AuthCustom:
		customName := strings.TrimSpace(opts["auth_custom_name"])
		if customName == "" {
			return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_param_missing")
		}
		a.CustomName = customName
	default:
		return AuthSpec{}, core.New(core.INVALID_QUERY, "rest_config_auth_unknown")
	}
	return a, nil
}
