package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

type stubVerifier struct {
	p   Principal
	err error
}

func (s stubVerifier) Verify(context.Context, string) (Principal, error) { return s.p, s.err }

type stubRevocations struct{ revoked bool }

func (s stubRevocations) Revoked(context.Context, string, string, time.Time) bool { return s.revoked }

func agentClaims() Principal {
	return Principal{Subject: "s", Tenant: "acme", AgentID: "analyst-1", JTI: "j1",
		IssuedAt: time.Unix(1, 0), ScopeSources: []string{"hr_db"}, BudgetRPM: 10}
}

func TestMCPChecker_AgentTokenStampsChannel(t *testing.T) {
	c, err := NewMCPChecker(stubVerifier{p: agentClaims()}, stubRevocations{})
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.Check(context.Background(), nil, "tok")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if p.Channel != ChannelMCP || p.SAN != "" || p.AgentID != "analyst-1" {
		t.Fatalf("principal = %+v", p)
	}
}

func TestMCPChecker_Refusals(t *testing.T) {
	operator := agentClaims()
	operator.AgentID = ""
	noScope := agentClaims()
	noScope.ScopeSources = nil
	cases := map[string]struct {
		v   OIDCVerifier
		rev RevocationChecker
		tok string
	}{
		"empty bearer":   {stubVerifier{p: agentClaims()}, stubRevocations{}, ""},
		"verifier error": {stubVerifier{err: errors.New("bad sig")}, stubRevocations{}, "tok"},
		"operator token": {stubVerifier{p: operator}, stubRevocations{}, "tok"},
		"revoked":        {stubVerifier{p: agentClaims()}, stubRevocations{revoked: true}, "tok"},
		"empty scope":    {stubVerifier{p: noScope}, stubRevocations{}, "tok"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c, err := NewMCPChecker(tc.v, tc.rev)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Check(context.Background(), nil, tc.tok); err == nil {
				t.Fatal("want refusal")
			}
		})
	}
}

func TestNewMCPChecker_RequiresRevocations(t *testing.T) {
	if _, err := NewMCPChecker(stubVerifier{}, nil); err == nil {
		t.Fatal("an MCP checker with no revocation source must refuse to build")
	}
}

func TestAuthenticator_UnchangedAfterExtract(t *testing.T) {
	a, err := NewAuthenticator(stubVerifier{p: agentClaims()}, []string{"sdk.internal"}, stubRevocations{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Check(context.Background(), nil, "tok"); err == nil {
		t.Fatal("mTLS authenticator must still refuse a missing client cert")
	}
}

func TestAgentPrincipal_CopiesChannel(t *testing.T) {
	gp := agentClaims()
	gp.Channel = ChannelMCP
	p, err := AgentPrincipal(gp, gp.Tenant)
	if err != nil || p.Channel != "mcp" {
		t.Fatalf("p=%+v err=%v", p, err)
	}
}

func discoveryMCP(t *testing.T, v stubVerifier, d MCPDiscovery) http.Handler {
	t.Helper()
	chk, err := NewMCPChecker(v, stubRevocations{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, &fakeMCPFederator{})
	if err != nil {
		t.Fatal(err)
	}
	return NewMCPHandler(c, chk, "test", nil, false, d)
}

func TestMCPChallengeNamesMetadata(t *testing.T) {
	on := MCPDiscovery{ResourceURL: "https://beta.example.com/mcp", AuthorizationServer: "https://beta.example.com"}
	operator := agentClaims()
	operator.AgentID = ""
	cases := []struct {
		name       string
		v          stubVerifier
		d          MCPDiscovery
		wantCode   int
		wantHeader string
	}{
		{"configured, bad token", stubVerifier{err: errors.New("expired")}, on, 401,
			`Bearer resource_metadata="https://beta.example.com/.well-known/oauth-protected-resource"`},
		{"resource URL without a path", stubVerifier{err: errors.New("expired")},
			MCPDiscovery{ResourceURL: "https://h:8443", AuthorizationServer: "https://c"}, 401,
			`Bearer resource_metadata="https://h:8443/.well-known/oauth-protected-resource"`},
		{"unset", stubVerifier{err: errors.New("expired")}, MCPDiscovery{}, 401, "Bearer"},
		{"resource only", stubVerifier{err: errors.New("expired")}, MCPDiscovery{ResourceURL: on.ResourceURL}, 401, "Bearer"},
		{"authorization server only", stubVerifier{err: errors.New("expired")}, MCPDiscovery{AuthorizationServer: on.AuthorizationServer}, 401, "Bearer"},
		{"invalid URL", stubVerifier{err: errors.New("expired")},
			MCPDiscovery{ResourceURL: "https://h/\"x", AuthorizationServer: "https://c"}, 401, "Bearer"},
		{"non-agent token stays 403", stubVerifier{p: operator}, on, 403, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := post(discoveryMCP(t, tc.v, tc.d), initBody, nil)
			if w.Code != tc.wantCode || w.Header().Get("WWW-Authenticate") != tc.wantHeader {
				t.Fatalf("code=%d www=%q, want %d %q", w.Code, w.Header().Get("WWW-Authenticate"), tc.wantCode, tc.wantHeader)
			}
		})
	}
}

func TestProtectedResourceMetadata(t *testing.T) {
	on := MCPDiscovery{ResourceURL: "https://beta.example.com/mcp", AuthorizationServer: "https://beta.example.com"}
	cases := []struct {
		name     string
		d        MCPDiscovery
		method   string
		wantCode int
	}{
		{"configured", on, http.MethodGet, http.StatusOK},
		{"unset", MCPDiscovery{}, http.MethodGet, http.StatusNotFound},
		{"resource only", MCPDiscovery{ResourceURL: on.ResourceURL}, http.MethodGet, http.StatusNotFound},
		{"authorization server only", MCPDiscovery{AuthorizationServer: on.AuthorizationServer}, http.MethodGet, http.StatusNotFound},
		{"invalid URL", MCPDiscovery{ResourceURL: "ftp://h/mcp", AuthorizationServer: on.AuthorizationServer}, http.MethodGet, http.StatusNotFound},
		{"POST is not the document", on, http.MethodPost, http.StatusMethodNotAllowed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := discoveryMCP(t, stubVerifier{err: errors.New("no token")}, tc.d)
			r := httptest.NewRequest(tc.method, protectedResourcePath, nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.wantCode {
				t.Fatalf("code=%d want %d body=%s", w.Code, tc.wantCode, w.Body)
			}
			if tc.wantCode != http.StatusOK {
				return
			}
			var got map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"resource": on.ResourceURL, "authorization_servers": []any{on.AuthorizationServer},
				"bearer_methods_supported": []any{"header"}}
			if !reflect.DeepEqual(got, want) || w.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("doc=%v type=%q, want %v", got, w.Header().Get("Content-Type"), want)
			}
		})
	}
}

func TestMCPDiscoveryValidate(t *testing.T) {
	cases := []struct {
		name    string
		d       MCPDiscovery
		wantErr bool
	}{
		{"both unset", MCPDiscovery{}, false},
		{"both https", MCPDiscovery{"https://h/mcp", "https://c"}, false},
		{"http allowed for local dev", MCPDiscovery{"http://127.0.0.1:9443/mcp", "http://127.0.0.1:9090"}, false},
		{"relative", MCPDiscovery{"/mcp", "https://c"}, true},
		{"no scheme", MCPDiscovery{"h/mcp", "https://c"}, true},
		{"other scheme", MCPDiscovery{"https://h/mcp", "file:///etc"}, true},
		{"credentials", MCPDiscovery{"https://u:p@h/mcp", "https://c"}, true},
		{"query", MCPDiscovery{"https://h/mcp?x=1", "https://c"}, true},
		{"fragment", MCPDiscovery{"https://h/mcp#x", "https://c"}, true},
		{"quote splits the header", MCPDiscovery{"https://h/m\"cp", "https://c"}, true},
		{"backslash", MCPDiscovery{"https://h/m\\cp", "https://c"}, true},
		{"quote in the authorization server", MCPDiscovery{"https://h/mcp", "https://c/\"x"}, true},
		{"CRLF", MCPDiscovery{"https://h/mcp\r\nX: y", "https://c"}, true},
		{"space", MCPDiscovery{"https://h/m cp", "https://c"}, true},
		{"tab", MCPDiscovery{"https://h/m\tcp", "https://c"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.d.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("Validate() = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestPathInsertedProtectedResource(t *testing.T) {
	on := MCPDiscovery{ResourceURL: "https://beta.example.com/mcp", AuthorizationServer: "https://beta.example.com"}
	nested := MCPDiscovery{ResourceURL: "https://beta.example.com/data/mcp", AuthorizationServer: "https://beta.example.com"}
	noPath := MCPDiscovery{ResourceURL: "https://beta.example.com", AuthorizationServer: "https://beta.example.com"}
	cases := []struct {
		name     string
		d        MCPDiscovery
		path     string
		wantCode int
	}{
		{"configured", on, protectedResourcePath + "/mcp", http.StatusOK},
		{"nested resource path", nested, protectedResourcePath + "/data/mcp", http.StatusOK},
		{"another path is not the document", on, protectedResourcePath + "/other", http.StatusNotFound},
		{"resource without a path has no inserted form", noPath, protectedResourcePath + "/mcp", http.StatusNotFound},
		{"discovery off", MCPDiscovery{ResourceURL: on.ResourceURL}, protectedResourcePath + "/mcp", http.StatusNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := discoveryMCP(t, stubVerifier{err: errors.New("no token")}, tc.d)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if w.Code != tc.wantCode {
				t.Fatalf("code=%d want %d body=%s", w.Code, tc.wantCode, w.Body)
			}
			if tc.wantCode != http.StatusOK {
				return
			}
			root := httptest.NewRecorder()
			h.ServeHTTP(root, httptest.NewRequest(http.MethodGet, protectedResourcePath, nil))
			if root.Code != http.StatusOK || w.Body.String() != root.Body.String() || w.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("inserted doc %q (%s) differs from root doc %q", w.Body, w.Header().Get("Content-Type"), root.Body)
			}
		})
	}
}
