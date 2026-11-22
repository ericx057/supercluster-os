package gateway

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

type HTTPOption func(*httpConfig)

type httpConfig struct {
	operatorPrefix  string
	operatorHandler http.Handler
}

func WithOperatorAPI(prefix string, h http.Handler) HTTPOption {
	return func(c *httpConfig) {
		c.operatorPrefix = prefix
		c.operatorHandler = h
	}
}

// Nil arguments panic.
func NewHTTPHandler(core *Core, checker Checker, opts ...HTTPOption) http.Handler {
	if core == nil {
		panic("gateway.NewHTTPHandler: core must not be nil")
	}
	if checker == nil {
		panic("gateway.NewHTTPHandler: checker must not be nil")
	}
	var cfg httpConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	mux := http.NewServeMux()

	auth := authMiddleware(checker)

	if cfg.operatorHandler != nil {
		if !strings.HasSuffix(cfg.operatorPrefix, "/") {
			panic("gateway.WithOperatorAPI: prefix must end in / to mount a subtree")
		}
		mux.Handle(cfg.operatorPrefix, auth(cfg.operatorHandler))
	}

	mux.Handle("POST /v1/profile", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleProfile(w, r, core)
	})))

	mux.Handle("POST /v1/cleanse_preview", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleCleansePreview(w, r, core)
	})))

	mux.Handle("GET /v1/clean_job/{id}/status", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleCleanJobStatus(w, r, core)
	})))

	mux.Handle("POST /v1/federated-query", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleFederatedQuery(w, r, core)
	})))

	mux.Handle("GET /v1/catalog", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleCatalog(w, r, core)
	})))

	mux.Handle("POST /v1/parcel/issue", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleParcelIssue(w, r, core)
	})))

	mux.Handle("POST /v1/parcel/handoff", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleParcelHandoff(w, r, core)
	})))

	mux.Handle("POST /v1/parcel/delegate", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleParcelDelegate(w, r, core)
	})))

	mux.Handle("POST /v1/parcel/open", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleParcelOpen(w, r, core)
	})))

	mux.Handle("POST /v1/parcel/spend", auth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleParcelSpend(w, r, core)
	})))

	return mux
}

func authMiddleware(checker Checker) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			certs := tlsCerts(r)
			bearer := bearerToken(r)

			principal, err := checker.Check(r.Context(), certs, bearer)
			if err != nil {
				writeJSONError(w, err)
				return
			}

			ctx := context.WithValue(r.Context(), principalKey, principal)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// nil without TLS, which the Checker denies.
func tlsCerts(r *http.Request) []*x509.Certificate {
	if r.TLS == nil {
		return nil
	}
	return r.TLS.PeerCertificates
}

func bearerToken(r *http.Request) string {
	return stripBearerScheme(r.Header.Get("Authorization"))
}

// A value without the scheme is passed through unchanged.
func stripBearerScheme(authorization string) string {
	return strings.TrimPrefix(authorization, "Bearer ")
}

type profileReq struct {
	Tenant         string `json:"tenant"`
	Source         string `json:"source"`
	Region         string `json:"region"`
	RulesetName    string `json:"ruleset_name"`
	RulesetVersion int64  `json:"ruleset_version"`
}

type cleansePreviewReq struct {
	Tenant     string `json:"tenant"`
	OperatorID string `json:"operator_id"`
	Name       string `json:"name"`
	Version    int64  `json:"version"`
}

type profileResp struct {
	Metrics []Metric `json:"metrics"`
}

type cleansePreviewResp struct {
	Result Preview `json:"result"`
}

// Predicates is proto3-JSON FilterDoc, decoded by the gRPC surface's converter.
type federatedTargetReq struct {
	Source     string          `json:"source"`
	Object     string          `json:"object"`
	Fields     []string        `json:"fields"`
	Predicates json.RawMessage `json:"predicates,omitempty"`
}

// Tenant is decoded but ignored; Core forces the authoritative tenant.
type federatedQueryReq struct {
	Tenant  string               `json:"tenant"`
	Targets []federatedTargetReq `json:"targets"`
	Links   []string             `json:"links"`
	Limit   int                  `json:"limit"`
}

// No content field: a child's accesses are exactly the union of its parents'.
type parcelHandoffReq struct {
	Parents []string `json:"parents"`
	To      string   `json:"to"`
}

type parcelOpenReq struct {
	Wire string `json:"wire"`
}

// Not restricted to service callers: every field only narrows the spend.
type parcelSpendReq struct {
	Wire       string   `json:"wire"`
	Redeemer   string   `json:"redeemer"`
	Workflow   string   `json:"workflow"`
	Scope      []string `json:"scope"`
	BudgetRPM  int      `json:"budget_rpm"`
	BudgetCost int64    `json:"budget_cost"`
	Class      string   `json:"class"`
	Source     string   `json:"source"`
	Table      string   `json:"table"`
}

// The wire alone: any row-derived field (count, hash, digest) would hand back the rows
// the issuer must never hold.
type parcelWireResp struct {
	Wire string `json:"wire"`
}

// Open and handoff bodies carry attacker-supplied wire strings.
const maxParcelBodyBytes = 64 << 10

// Larger than the parcel cap: federated-query bodies can be large but legitimate.
const maxRequestBodyBytes = 1 << 20

// Strict decoding: an unknown field refuses rather than silently widening the request.
func decodeParcelBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxParcelBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		// Fixed message: parser and body-cap details must not leak.
		writeJSONError(w, errInvalidQuery("malformed or unsupported JSON body"))
		return false
	}
	return true
}

func handleProfile(w http.ResponseWriter, r *http.Request, core *Core) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	var req profileReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		// Fixed message: JSON parser detail must not leak.
		writeJSONError(w, errInvalidQuery("malformed JSON"))
		return
	}

	out, err := core.Profile(r.Context(), ProfileIn{
		Tenant:         req.Tenant,
		Source:         req.Source,
		Region:         req.Region,
		RulesetName:    req.RulesetName,
		RulesetVersion: req.RulesetVersion,
	})
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, profileResp{Metrics: out.Metrics})
}

func handleCleansePreview(w http.ResponseWriter, r *http.Request, core *Core) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	var req cleansePreviewReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		// Fixed message: JSON parser detail must not leak.
		writeJSONError(w, errInvalidQuery("malformed JSON"))
		return
	}

	out, err := core.CleansePreview(r.Context(), PreviewIn{
		Tenant:     req.Tenant,
		OperatorID: req.OperatorID,
		Name:       req.Name,
		Version:    req.Version,
	})
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, cleansePreviewResp{Result: out.Result})
}

func handleCleanJobStatus(w http.ResponseWriter, r *http.Request, core *Core) {
	id := r.PathValue("id")

	// The tenant param is always overwritten by Core, never trusted.
	tenant := r.URL.Query().Get("tenant")

	jobStatus, err := core.CleanJobStatus(r.Context(), StatusIn{
		Tenant: tenant,
		JobID:  id,
	})
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, jobStatus)
}

func federatedTargets(in []federatedTargetReq) ([]FederatedTarget, error) {
	out := make([]FederatedTarget, len(in))
	for i, t := range in {
		out[i] = FederatedTarget{Source: t.Source, Object: t.Object, Fields: t.Fields}
		if len(t.Predicates) == 0 {
			continue
		}
		var filterProto sdkwire.FilterDoc
		if err := protojson.Unmarshal(t.Predicates, &filterProto); err != nil {
			return nil, errInvalidQuery("malformed predicates")
		}
		pred, err := sdkwire.FilterDocFromProto(&filterProto)
		if err != nil {
			return nil, err
		}
		out[i].Predicates = pred
	}
	return out, nil
}

func handleFederatedQuery(w http.ResponseWriter, r *http.Request, core *Core) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // an unknown field is refused, never silently dropped
	var req federatedQueryReq
	if err := dec.Decode(&req); err != nil {
		// Fixed message: JSON parser detail must not leak.
		writeJSONError(w, errInvalidQuery("malformed or unsupported JSON body"))
		return
	}

	targets, err := federatedTargets(req.Targets)
	if err != nil {
		writeJSONError(w, err)
		return
	}

	out, err := core.FederatedQuery(r.Context(), FederatedQuery{
		Targets: targets,
		Links:   req.Links,
		Limit:   req.Limit,
	})
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, out)
}

func handleCatalog(w http.ResponseWriter, r *http.Request, core *Core) {
	out, err := core.Catalog(r.Context())
	if err != nil {
		writeJSONError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// Returns the sealed wire, never the rows the gated read produced.
func handleParcelIssue(w http.ResponseWriter, r *http.Request, core *Core) {
	var req federatedQueryReq
	if !decodeParcelBody(w, r, &req) {
		return
	}

	targets, err := federatedTargets(req.Targets)
	if err != nil {
		writeJSONError(w, err)
		return
	}

	wire, err := core.ParcelIssue(r.Context(), FederatedQuery{
		Targets: targets,
		Links:   req.Links,
		Limit:   req.Limit,
	})
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, parcelWireResp{Wire: wire})
}

func handleParcelHandoff(w http.ResponseWriter, r *http.Request, core *Core) {
	var req parcelHandoffReq
	if !decodeParcelBody(w, r, &req) {
		return
	}

	wire, err := core.ParcelHandoff(r.Context(), req.Parents, req.To)
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, parcelWireResp{Wire: wire})
}

// Open is the replayed read, gated under the presenting caller's own principal.
func handleParcelOpen(w http.ResponseWriter, r *http.Request, core *Core) {
	var req parcelOpenReq
	if !decodeParcelBody(w, r, &req) {
		return
	}

	out, err := core.ParcelOpen(r.Context(), req.Wire)
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, out)
}

// The redeemer is the verified caller, stamped by the port; a body field for it would
// reopen capability transfer.
func handleParcelDelegate(w http.ResponseWriter, r *http.Request, core *Core) {
	var req parcelHandoffReq
	if !decodeParcelBody(w, r, &req) {
		return
	}

	wire, err := core.ParcelDelegate(r.Context(), req.Parents, req.To)
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, parcelWireResp{Wire: wire})
}

// Refused unless the sealed Redeemer matches the asserted proposer.
func handleParcelSpend(w http.ResponseWriter, r *http.Request, core *Core) {
	var req parcelSpendReq
	if !decodeParcelBody(w, r, &req) {
		return
	}

	out, err := core.ParcelSpend(r.Context(), ParcelSpendRequest{
		Wire:       req.Wire,
		Redeemer:   req.Redeemer,
		Workflow:   req.Workflow,
		Scope:      req.Scope,
		BudgetRPM:  req.BudgetRPM,
		BudgetCost: req.BudgetCost,
		Class:      req.Class,
		Source:     req.Source,
		Table:      req.Table,
	})
	if err != nil {
		writeJSONError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, out)
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func errInvalidQuery(msg string) error {
	return core.New(core.INVALID_QUERY, msg)
}
