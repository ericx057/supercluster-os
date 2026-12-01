package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	mcpMaxRequestBytes  = 1 << 20
	mcpMaxResponseBytes = 1 << 20
)

// JSON-RPC 2.0 reserved error codes.
const (
	rpcParseError     = -32700
	rpcInvalidRequest = -32600
	rpcMethodNotFound = -32601
	rpcInternalError  = -32603
)

// mcpMethods is the allowlist; anything else is answered method-not-found before the SDK.
var mcpMethods = map[string]bool{
	"initialize": true, "notifications/initialized": true, "notifications/cancelled": true,
	"ping": true, "server/discover": true, "tools/list": true, "tools/call": true,
}

type mcpReqDoneKey struct{}

// The SDK ctx does not cancel on disconnect for older protocols.
func requestDone(ctx context.Context) <-chan struct{} {
	done, _ := ctx.Value(mcpReqDoneKey{}).(<-chan struct{})
	return done
}

const mcpMaxIDBytes = 256

func safeID(id json.RawMessage) bool {
	if len(id) == 0 || len(id) > mcpMaxIDBytes {
		return false
	}
	first := id[0]
	isStringOrNumber := first == '"' || first == '-' || (first >= '0' && first <= '9')
	return isStringOrNumber
}

// With requireOptIn, the live bundle must be the caller's tenant's and list mcp.
func mcpGuard(c *Core, next http.Handler, policySvc *policy.Service, requireOptIn bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := c.resolvePrincipal(r.Context())
		if err != nil { // e.g. a token minted for another tenant
			writeJSONError(w, core.New(core.PERMISSION_DENIED, "agent not authorized for this endpoint"))
			return
		}
		if !principal.IsAgent() {
			writeJSONError(w, core.New(core.PERMISSION_DENIED, "agent credentials required"))
			return
		}
		if requireOptIn && !mcpOptedIn(policySvc, principal.Tenant) {
			writeJSONError(w, core.New(core.PERMISSION_DENIED, "mcp not enabled for tenant"))
			return
		}
		if r.Method != http.MethodPost {
			next.ServeHTTP(w, r) // SDK answers 405 with Allow: POST
			return
		}
		// The SDK skips its supported-version check for lexicographically newer strings.
		if v := r.Header.Get("MCP-Protocol-Version"); v != "" && !slices.Contains(mcp.SupportedProtocolVersions(), v) {
			http.Error(w, "unsupported protocol version", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, mcpMaxRequestBytes))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "could not read request body", http.StatusBadRequest)
			}
			return
		}
		id, method, ok := mcpEnvelope(body)
		if !ok {
			if json.Valid(body) {
				writeRPCError(w, http.StatusBadRequest, nil, rpcInvalidRequest, "invalid request")
			} else {
				writeRPCError(w, http.StatusBadRequest, nil, rpcParseError, "parse error")
			}
			return
		}
		if !mcpMethods[method] {
			if id == nil {
				w.WriteHeader(http.StatusAccepted) // notifications get no response
				return
			}
			writeMethodNotFound(w, id)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), mcpReqDoneKey{}, r.Context().Done()))
		r.Body = io.NopCloser(bytes.NewReader(body))
		buffered := &boundedWriter{header: http.Header{}}
		next.ServeHTTP(buffered, r)
		buffered.flushTo(w, id)
	})
}

// mcpOptedIn fails closed on a nil service, no active bundle or another tenant's bundle.
func mcpOptedIn(svc *policy.Service, tenant string) bool {
	if svc == nil {
		return false
	}
	bundle := svc.ActiveBundle()
	return bundle != nil && bundle.Tenant == tenant && slices.Contains(bundle.Policy.Channels, "mcp")
}

// Exact, case-sensitive keys: stdlib Unmarshal would let "Method" smuggle a second
// method past the allowlist.
func mcpEnvelope(body []byte) (id json.RawMessage, method string, ok bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, "", false
	}
	seen := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		key, isStr := t.(string)
		if err != nil || !isStr || seen[strings.ToLower(key)] {
			return nil, "", false
		}
		seen[strings.ToLower(key)] = true
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return nil, "", false
		}
		switch key {
		case "id":
			id = value
		case "method":
			if json.Unmarshal(value, &method) != nil {
				return nil, "", false
			}
		}
	}
	if t, err := dec.Token(); err != nil || t != json.Delim('}') {
		return nil, "", false
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, "", false
	}
	return id, method, true
}

func writeMethodNotFound(w http.ResponseWriter, id json.RawMessage) {
	if !safeID(id) {
		writeRPCError(w, http.StatusOK, nil, rpcInvalidRequest, "invalid request")
		return
	}
	writeRPCError(w, http.StatusOK, id, rpcMethodNotFound, "method not found")
}

func writeRPCError(w http.ResponseWriter, status int, id json.RawMessage, code int, msg string) {
	if id == nil {
		id = json.RawMessage("null")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"jsonrpc": "2.0", "id": id,
		"error": map[string]any{"code": code, "message": msg},
	})
}

// Over the ceiling the response becomes a fixed 502 JSON-RPC error.
type boundedWriter struct {
	header   http.Header
	status   int
	buf      bytes.Buffer
	overflow bool
}

func (b *boundedWriter) Header() http.Header { return b.header }
func (b *boundedWriter) WriteHeader(s int) {
	if b.status == 0 {
		b.status = s
	}
}
func (b *boundedWriter) Write(p []byte) (int, error) {
	if b.overflow || b.buf.Len()+len(p) > mcpMaxResponseBytes {
		b.overflow = true
		b.buf.Reset()
		return len(p), nil
	}
	return b.buf.Write(p)
}

func (b *boundedWriter) flushTo(w http.ResponseWriter, id json.RawMessage) {
	if b.overflow {
		// 502, not 413: the tool already ran, so the client must not shrink and retry its request.
		if !safeID(id) {
			id = nil
		}
		writeRPCError(w, http.StatusBadGateway, id, rpcInternalError, "response too large")
		return
	}
	for k, v := range b.header {
		w.Header()[k] = v
	}
	if b.status == 0 {
		b.status = http.StatusOK
	}
	w.WriteHeader(b.status)
	_, _ = w.Write(b.buf.Bytes())
}
