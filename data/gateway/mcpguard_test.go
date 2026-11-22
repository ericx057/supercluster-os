package gateway

import (
	"bytes"
	"context"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const initBody = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}`

type fakeMCPFederator struct {
	catalog      UnifiedSchema
	result       FederatedResult
	err          error
	gotQuery     FederatedQuery
	gotPrincipal agent.Principal
	catalogCalls int
}

func (f *fakeMCPFederator) FederatedQuery(_ context.Context, p agent.Principal, q FederatedQuery) (FederatedResult, error) {
	f.gotPrincipal, f.gotQuery = p, q
	return f.result, f.err
}

func (f *fakeMCPFederator) Catalog(_ context.Context, p agent.Principal) (UnifiedSchema, error) {
	f.gotPrincipal = p
	f.catalogCalls++
	return f.catalog, f.err
}

func (f *fakeMCPFederator) ParcelIssue(context.Context, agent.Principal, FederatedQuery) (string, error) {
	return "", core.New(core.PERMISSION_DENIED, "unused")
}

func (f *fakeMCPFederator) ParcelHandoff(context.Context, agent.Principal, []string, string) (string, error) {
	return "", core.New(core.PERMISSION_DENIED, "unused")
}

func (f *fakeMCPFederator) ParcelDelegate(context.Context, agent.Principal, []string, string) (string, error) {
	return "", core.New(core.PERMISSION_DENIED, "unused")
}

func (f *fakeMCPFederator) ParcelOpen(context.Context, agent.Principal, string) (FederatedResult, error) {
	return FederatedResult{}, core.New(core.PERMISSION_DENIED, "unused")
}

func (f *fakeMCPFederator) ParcelSpend(context.Context, agent.Principal, ParcelSpendRequest) (FederatedResult, error) {
	return FederatedResult{}, core.New(core.PERMISSION_DENIED, "unused")
}

func newTestMCP(t *testing.T, claims Principal) http.Handler {
	t.Helper()
	chk, err := NewMCPChecker(stubVerifier{p: claims}, stubRevocations{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, &fakeMCPFederator{})
	if err != nil {
		t.Fatal(err)
	}
	return NewMCPHandler(c, chk, "test", nil, false)
}

func post(h http.Handler, body string, hdr map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer tok")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestMCPGuard_InitializeSucceeds(t *testing.T) {
	w := post(newTestMCP(t, agentClaims()), initBody, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"tools"`) {
		t.Fatalf("code=%d body=%s", w.Code, w.Body)
	}
	if strings.Contains(w.Body.String(), `"logging"`) {
		t.Fatal("logging capability must not be advertised")
	}
}

func TestMCPGuard_AcceptJSONOnlyIsSDK400(t *testing.T) {
	w := post(newTestMCP(t, agentClaims()), initBody, map[string]string{"Accept": "application/json"})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("the SDK requires both Accept types, got %d %s", w.Code, w.Body)
	}
}

func TestMCPGuard_NotificationAccepted(t *testing.T) {
	w := post(newTestMCP(t, agentClaims()), `{"jsonrpc":"2.0","method":"notifications/initialized"}`, nil)
	if w.Code != http.StatusAccepted {
		t.Fatalf("code=%d body=%s", w.Code, w.Body)
	}
}

func TestMCPGuard_Refusals(t *testing.T) {
	cases := map[string]struct {
		body string
		hdr  map[string]string
		want int
	}{
		"origin header":        {initBody, map[string]string{"Origin": "https://evil.example"}, http.StatusForbidden},
		"batch array":          {"[" + initBody + "]", nil, http.StatusBadRequest},
		"case-variant dup":     {`{"jsonrpc":"2.0","id":1,"method":"resources/list","Method":"ping"}`, nil, http.StatusBadRequest},
		"duplicate method":     {`{"jsonrpc":"2.0","id":1,"method":"ping","method":"resources/list"}`, nil, http.StatusBadRequest},
		"subscriptions listen": {`{"jsonrpc":"2.0","id":2,"method":"subscriptions/listen","params":{}}`, map[string]string{"Mcp-Method": "tools/list"}, http.StatusOK},
		"not json":             {"nope", nil, http.StatusBadRequest},
		"oversized":            {`{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":"` + strings.Repeat("a", 1<<20) + `"}}`, nil, http.StatusRequestEntityTooLarge},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			w := post(newTestMCP(t, agentClaims()), tc.body, tc.hdr)
			if w.Code != tc.want {
				t.Fatalf("code=%d want %d body=%s", w.Code, tc.want, w.Body)
			}
			if name == "subscriptions listen" && !strings.Contains(w.Body.String(), "-32601") {
				t.Fatalf("want method-not-found, got %s", w.Body)
			}
		})
	}
}

func TestMCPGuard_OperatorRefusedBeforeSDK(t *testing.T) {
	op := agentClaims()
	op.AgentID = ""
	w := post(newTestMCP(t, op), initBody, nil)
	if w.Code != http.StatusForbidden || w.Header().Get("WWW-Authenticate") != "" || strings.Contains(w.Body.String(), "tools") {
		t.Fatalf("code=%d challenge=%q body=%s", w.Code, w.Header().Get("WWW-Authenticate"), w.Body)
	}
}

func TestMCPGuard_OtherMethodsGetSDK405(t *testing.T) {
	h := newTestMCP(t, agentClaims())
	for _, m := range []string{http.MethodGet, http.MethodDelete, http.MethodOptions} {
		r := httptest.NewRequest(m, "/mcp", nil)
		r.Header.Set("Authorization", "Bearer tok")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusMethodNotAllowed {
			b, _ := io.ReadAll(w.Body)
			t.Fatalf("%s: code=%d body=%s", m, w.Code, b)
		}
	}
}

func TestMCPGuard_OnlyMCPPath(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/federated-query", strings.NewReader("{}"))
	r.Header.Set("Authorization", "Bearer tok")
	w := httptest.NewRecorder()
	newTestMCP(t, agentClaims()).ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("SDK routes must not exist on the MCP listener, got %d", w.Code)
	}
}

type stubChecker struct{ p Principal }

func (s stubChecker) Check(context.Context, []*x509.Certificate, string) (Principal, error) {
	return s.p, nil
}

func newTestCore(t *testing.T) *Core {
	t.Helper()
	c, err := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, &fakeMCPFederator{})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestMCPGuard_OwnAgentCheckRefusesOperator(t *testing.T) {
	op := agentClaims()
	op.AgentID = ""
	reached := false
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true })
	h := authMiddleware(stubChecker{p: op})(mcpGuard(newTestCore(t), next, nil, false))
	w := post(h, initBody, nil)
	if w.Code != http.StatusForbidden || reached || strings.Contains(w.Body.String(), "tools") {
		t.Fatalf("code=%d reached=%v body=%s", w.Code, reached, w.Body)
	}
}

func TestMCPGuard_405CarriesAllowPost(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/mcp", nil)
	r.Header.Set("Authorization", "Bearer tok")
	w := httptest.NewRecorder()
	newTestMCP(t, agentClaims()).ServeHTTP(w, r)
	if w.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("Allow=%q", w.Header().Get("Allow"))
	}
}

func TestMCPGuard_UnknownNotificationGets202Empty(t *testing.T) {
	for _, m := range []string{"notifications/roots/list_changed", "notifications/progress"} {
		w := post(newTestMCP(t, agentClaims()), `{"jsonrpc":"2.0","method":"`+m+`"}`, nil)
		if w.Code != http.StatusAccepted || w.Body.Len() != 0 {
			t.Fatalf("%s: code=%d body=%q", m, w.Code, w.Body)
		}
	}
}

func TestMCPGuard_IDReflection(t *testing.T) {
	cases := map[string]struct{ id, wantID, wantCode string }{
		"string": {`"abc"`, `"id":"abc"`, "-32601"},
		"number": {`7`, `"id":7`, "-32601"},
		"object": {`{"a":1}`, `"id":null`, "-32600"},
		"array":  {`[1]`, `"id":null`, "-32600"},
		"bool":   {`true`, `"id":null`, "-32600"},
		"huge":   {`"` + strings.Repeat("a", 4096) + `"`, `"id":null`, "-32600"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			w := post(newTestMCP(t, agentClaims()), `{"jsonrpc":"2.0","id":`+tc.id+`,"method":"x"}`, nil)
			b := w.Body.String()
			if !strings.Contains(b, tc.wantID) || !strings.Contains(b, tc.wantCode) || len(b) > 512 {
				t.Fatalf("body=%s", b)
			}
		})
	}
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func TestMCPGuard_ReadErrorIs400NotTooLarge(t *testing.T) {
	h := newTestMCP(t, agentClaims())
	r := httptest.NewRequest(http.MethodPost, "/mcp", errReader{io.ErrUnexpectedEOF})
	r.Header.Set("Authorization", "Bearer tok")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("code=%d body=%s", w.Code, w.Body)
	}
}

func TestMCPGuard_ResponseOverflowIs502JSONRPC(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("a"), mcpMaxResponseBytes+1))
	})
	h := authMiddleware(stubChecker{p: agentClaims()})(mcpGuard(newTestCore(t), next, nil, false))
	w := post(h, `{"jsonrpc":"2.0","id":9,"method":"ping"}`, nil)
	if w.Code != http.StatusBadGateway || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("code=%d ct=%q", w.Code, w.Header().Get("Content-Type"))
	}
	if b := w.Body.String(); !strings.Contains(b, `"id":9`) || !strings.Contains(b, "-32603") || len(b) > 256 {
		t.Fatalf("body=%s", b)
	}
}

func TestMCPGuard_UnsupportedProtocolVersionIs400(t *testing.T) {
	for _, v := range []string{"zzzz", "2099-01-01", "2024-01-01"} {
		w := post(newTestMCP(t, agentClaims()), `{"jsonrpc":"2.0","id":3,"method":"ping"}`, map[string]string{"MCP-Protocol-Version": v})
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: code=%d body=%s", v, w.Code, w.Body)
		}
	}
	for _, v := range mcp.SupportedProtocolVersions() {
		w := post(newTestMCP(t, agentClaims()), initBody, map[string]string{"MCP-Protocol-Version": v})
		if strings.Contains(w.Body.String(), "unsupported protocol version") {
			t.Fatalf("supported %s refused by guard", v)
		}
	}
}

func TestMCPGuard_StashesRequestCancellation(t *testing.T) {
	var done <-chan struct{}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		done = requestDone(r.Context())
		w.WriteHeader(http.StatusAccepted)
	})
	h := authMiddleware(stubChecker{p: agentClaims()})(mcpGuard(newTestCore(t), next, nil, false))
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(httptest.NewRecorder(), r)
	if done == nil {
		t.Fatal("no request-done channel in ctx")
	}
	select {
	case <-done:
		t.Fatal("closed before cancel")
	default:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("not closed after cancel")
	}
}

func TestMCPGuard_MissingProtocolVersionServed(t *testing.T) {
	w := post(newTestMCP(t, agentClaims()), `{"jsonrpc":"2.0","id":3,"method":"ping"}`, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"result"`) {
		t.Fatalf("code=%d body=%s", w.Code, w.Body)
	}
}

func TestMCPGuard_PolicyOptIn(t *testing.T) {
	chk, err := NewMCPChecker(stubVerifier{p: agentClaims()}, stubRevocations{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, &fakeMCPFederator{})
	if err != nil {
		t.Fatal(err)
	}
	svcWith := func(tenant string, channels []string) *policy.Service {
		svc, err := policy.NewService(policy.WithServiceKeyRegistry(policy.NewInMemoryKeyRegistry()))
		if err != nil {
			t.Fatal(err)
		}
		p := policy.Policy{SchemaVersion: 1, Agents: map[string]policy.AgentPolicy{}, Channels: channels}
		if err := svc.ActivateDerivedPolicy(context.Background(), tenant, "all-roles", "v1", p); err != nil {
			t.Fatal(err)
		}
		return svc
	}
	empty, err := policy.NewService(policy.WithServiceKeyRegistry(policy.NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		svc    *policy.Service
		optIn  bool
		wantOK bool
	}{
		{"flag on, bundle without channels", svcWith("acme", nil), true, false},
		{"flag on, bundle with sdk only", svcWith("acme", []string{"sdk"}), true, false},
		{"flag on, bundle with mcp", svcWith("acme", []string{"mcp"}), true, true},
		{"flag off, bundle without channels", svcWith("acme", nil), false, true},
		{"flag off, nil service", nil, false, true},
		{"flag on, no active bundle", empty, true, false},
		{"flag on, nil service", nil, true, false},
		{"flag on, other tenant's bundle", svcWith("globex", []string{"mcp"}), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := post(NewMCPHandler(c, chk, "test", tc.svc, tc.optIn), initBody, nil)
			body := w.Body.String()
			if tc.wantOK {
				if w.Code != http.StatusOK || !strings.Contains(body, `"tools"`) {
					t.Fatalf("code=%d body=%s", w.Code, body)
				}
				return
			}
			if w.Code != http.StatusForbidden || strings.Contains(body, "tools") ||
				!strings.Contains(body, "mcp not enabled for tenant") || strings.Contains(body, "globex") {
				t.Fatalf("code=%d body=%s", w.Code, body)
			}
		})
	}
}
