package gateway

import (
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// NewMCPHandler serves POST /mcp: Origin refusal, agent auth, guard, then the SDK.
// An optional MCPDiscovery (at most one is read) adds the unauthenticated
// protected-resource document and names it in the 401 challenge.
func NewMCPHandler(c *Core, checker Checker, version string, policySvc *policy.Service, requireOptIn bool, disc ...MCPDiscovery) http.Handler {
	var discovery MCPDiscovery
	if len(disc) > 0 {
		discovery = disc[0]
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "supercluster-data-gateway", Version: version},
		&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}})
	registerTools(srv, c)
	sdk := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true,
			MaxRequestBodyBytes: mcpMaxRequestBytes, PropagateRequestCancellation: true})
	authed := mcpAuthMiddleware(checker, discovery.metadataURL())(mcpGuard(c, sdk, policySvc, requireOptIn))
	mux := http.NewServeMux()
	mux.Handle("/mcp", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.Header["Origin"]; ok {
			http.Error(w, "browser origins are not accepted", http.StatusForbidden)
			return
		}
		authed.ServeHTTP(w, r)
	}))
	if doc := discovery.document(); doc != nil {
		// No auth: it holds no secret, and a client with no token must read it to get one.
		serve := func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "public, max-age=300")
			_, _ = w.Write(doc)
		}
		mux.HandleFunc("GET "+protectedResourcePath, serve)
		if path := discovery.insertedPath(); path != "" {
			mux.HandleFunc("GET "+path, serve)
		}
	}
	return mux
}
