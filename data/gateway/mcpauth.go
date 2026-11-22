package gateway

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

const ChannelMCP = agent.ChannelMCP

// MCPChecker authenticates the bearer-only MCP listener: agent tokens only.
type MCPChecker struct {
	oidc OIDCVerifier
	rev  RevocationChecker
}

func NewMCPChecker(oidc OIDCVerifier, rev RevocationChecker) (*MCPChecker, error) {
	if oidc == nil || rev == nil {
		return nil, core.New(core.PERMISSION_DENIED, "mcp checker requires an oidc verifier and a revocation checker")
	}
	return &MCPChecker{oidc: oidc, rev: rev}, nil
}

// Check ignores client certificates; identity comes only from the signed token.
func (c *MCPChecker) Check(ctx context.Context, _ []*x509.Certificate, bearer string) (Principal, error) {
	p, err := verifyBearer(ctx, c.oidc, c.rev, bearer)
	if err != nil {
		return Principal{}, err
	}
	if p.AgentID == "" || len(p.ScopeSources) == 0 {
		return Principal{}, errNotAgent
	}
	p.Channel = ChannelMCP
	return p, nil
}

// A plain 403: refreshing a non-agent token cannot help.
var errNotAgent = core.New(core.PERMISSION_DENIED, "agent credentials required")

// At the listener root so a reverse proxy can route one fixed path to it.
const protectedResourcePath = "/.well-known/oauth-protected-resource"

// Both fields must be set to enable discovery; otherwise no document (404) and a bare
// Bearer challenge.
type MCPDiscovery struct {
	ResourceURL         string // public URL of the MCP endpoint, e.g. https://example.com/mcp
	AuthorizationServer string // the issuer of the server that mints agent tokens
}

// The URL is echoed into WWW-Authenticate, so a quote or CR/LF would be header injection.
func (d MCPDiscovery) Validate() error {
	for name, v := range map[string]string{"MCP_RESOURCE_URL": d.ResourceURL, "MCP_AUTHORIZATION_SERVER": d.AuthorizationServer} {
		if v == "" {
			continue
		}
		u, err := url.Parse(v)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" ||
			u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
			strings.ContainsAny(v, "\"\\ \t\r\n") {
			return fmt.Errorf("%s=%q must be an absolute http(s) URL without credentials, query, fragment, spaces or quotes", name, v)
		}
	}
	return nil
}

func (d MCPDiscovery) metadataURL() string {
	if d.ResourceURL == "" || d.AuthorizationServer == "" || d.Validate() != nil {
		return ""
	}
	u, _ := url.Parse(d.ResourceURL) // Validate parsed it
	return u.Scheme + "://" + u.Host + protectedResourcePath
}

// RFC 9728 section 3.1: https://h/mcp is described at /.well-known/oauth-protected-resource/mcp.
func (d MCPDiscovery) insertedPath() string {
	if d.metadataURL() == "" {
		return ""
	}
	u, _ := url.Parse(d.ResourceURL) // Validate parsed it
	if p := strings.TrimRight(u.EscapedPath(), "/"); p != "" {
		return protectedResourcePath + p
	}
	return ""
}

func (d MCPDiscovery) document() []byte {
	if d.metadataURL() == "" {
		return nil
	}
	b, _ := json.Marshal(map[string]any{"resource": d.ResourceURL,
		"authorization_servers": []string{d.AuthorizationServer}, "bearer_methods_supported": []string{"header"}})
	return b
}

// Turns the auth stage's 403 into a 401 Bearer challenge naming the discovery document.
type challengeWriter struct {
	http.ResponseWriter
	metadataURL string
}

func (c challengeWriter) WriteHeader(status int) {
	if status == http.StatusForbidden {
		status = http.StatusUnauthorized
		challenge := "Bearer"
		if c.metadataURL != "" {
			challenge += ` resource_metadata="` + c.metadataURL + `"`
		}
		c.Header().Set("WWW-Authenticate", challenge)
	}
	c.ResponseWriter.WriteHeader(status)
}

func mcpAuthMiddleware(checker Checker, metadataURL string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, err := checker.Check(r.Context(), tlsCerts(r), bearerToken(r))
			if err == errNotAgent {
				writeJSONError(w, err)
				return
			}
			if err != nil {
				writeJSONError(challengeWriter{w, metadataURL}, err)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey, p)))
		})
	}
}
