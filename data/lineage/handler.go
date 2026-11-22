package lineage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

const defaultMaxBody int64 = 64 * 1024

var ErrUnauthorised = errors.New("lineage: tenant claim required")

type TenantFn func(*http.Request) (string, error)

type AuditFn func(ctx context.Context, evt QueryAuditEvent)

type QueryAuditEvent struct {
	Tenant    string
	Operator  string
	Endpoint  string
	ResultID  string
	Direction string
	SeedCount int
	Err       string
	Timestamp time.Time
}

type HandlerOptions struct {
	Tenant  TenantFn
	Audit   AuditFn
	MaxBody int64
}

func NewWalkHandler(svc *Service, opts HandlerOptions) (http.Handler, error) {
	if svc == nil {
		return nil, fmt.Errorf("handler: service: nil")
	}
	if opts.Tenant == nil {
		return nil, fmt.Errorf("handler: tenant fn: nil")
	}
	return &walkHandler{svc: svc, opts: applyHandlerDefaults(opts)}, nil
}

func NewForgottenHandler(svc *Service, opts HandlerOptions) (http.Handler, error) {
	if svc == nil {
		return nil, fmt.Errorf("handler: service: nil")
	}
	if opts.Tenant == nil {
		return nil, fmt.Errorf("handler: tenant fn: nil")
	}
	return &forgottenHandler{svc: svc, opts: applyHandlerDefaults(opts)}, nil
}

func applyHandlerDefaults(opts HandlerOptions) HandlerOptions {
	if opts.MaxBody <= 0 {
		opts.MaxBody = defaultMaxBody
	}
	return opts
}

type walkHandler struct {
	svc  *Service
	opts HandlerOptions
}

func (h *walkHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	evt := QueryAuditEvent{Endpoint: "walk", Timestamp: time.Now().UTC()}
	defer runAuditHook(r.Context(), h.opts.Audit, &evt)

	if r.Method != http.MethodGet {
		evt.Err = "method not allowed"
		respondError(w, http.StatusMethodNotAllowed, evt.Err)
		slog.Info("lineage walk: rejected", "method", r.Method, "err", evt.Err)
		return
	}
	resultID, direction, ok := parseWalkQuery(r)
	if !ok {
		evt.Err = "bad request"
		respondError(w, http.StatusBadRequest, evt.Err)
		slog.Info("lineage walk: rejected", "err", evt.Err)
		return
	}
	evt.ResultID = resultID.String()
	evt.Direction = direction.String()

	tenant, err := h.opts.Tenant(r)
	if err != nil {
		mapAndRespond(w, &evt, err)
		slog.Info("lineage walk: tenant rejected", "err", evt.Err)
		return
	}
	evt.Tenant = tenant

	res, walkErr := h.svc.Walk(r.Context(), tenant, resultID, direction)
	if walkErr != nil && !isWalkBoundsError(walkErr) {
		mapAndRespond(w, &evt, walkErr)
		slog.Error("lineage walk: internal", "tenant", tenant, "err", walkErr)
		return
	}
	if walkErr != nil {
		res.Truncated = true
	}
	writeJSON(w, http.StatusOK, res)
	slog.Info("lineage walk: ok",
		"tenant", tenant, "result_id", evt.ResultID, "direction", evt.Direction,
		"nodes", len(res.Nodes), "truncated", res.Truncated)
}

func runAuditHook(ctx context.Context, hook AuditFn, evt *QueryAuditEvent) {
	if hook == nil {
		return
	}
	defer func() {
		if rec := recover(); rec != nil {
			slog.Error("lineage handler: audit hook panic", "panic", rec)
		}
	}()
	hook(ctx, *evt)
}

func parseWalkQuery(r *http.Request) (ResultID, Direction, bool) {
	q := r.URL.Query()
	rawID := q.Get("result_id")
	rawDir := q.Get("direction")
	if rawID == "" || rawDir == "" {
		return "", 0, false
	}
	id, err := ParseResultID(rawID)
	if err != nil {
		return "", 0, false
	}
	dir, ok := parseDirection(rawDir)
	if !ok {
		return "", 0, false
	}
	return id, dir, true
}

func parseDirection(s string) (Direction, bool) {
	switch s {
	case "forward":
		return DirectionForward, true
	case "backward":
		return DirectionBackward, true
	default:
		return 0, false
	}
}

type forgottenHandler struct {
	svc  *Service
	opts HandlerOptions
}

type forgottenSeedWire struct {
	RowHash  string `json:"row_hash"`
	ResultID string `json:"result_id"`
}

type forgottenRequestWire struct {
	Seeds []forgottenSeedWire `json:"seeds"`
}

func (h *forgottenHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	evt := QueryAuditEvent{Endpoint: "forgotten", Timestamp: time.Now().UTC()}
	defer runAuditHook(r.Context(), h.opts.Audit, &evt)

	if r.Method != http.MethodPost {
		evt.Err = "method not allowed"
		respondError(w, http.StatusMethodNotAllowed, evt.Err)
		slog.Info("lineage forgotten: rejected", "method", r.Method, "err", evt.Err)
		return
	}
	body, sizeStatus, sizeMsg := readForgottenBody(r, h.opts.MaxBody)
	if sizeStatus != 0 {
		evt.Err = sizeMsg
		respondError(w, sizeStatus, sizeMsg)
		slog.Info("lineage forgotten: rejected", "err", sizeMsg)
		return
	}
	seeds, ok := parseForgottenSeeds(body)
	if !ok {
		evt.Err = "bad request"
		respondError(w, http.StatusBadRequest, evt.Err)
		slog.Info("lineage forgotten: rejected", "err", evt.Err)
		return
	}
	evt.SeedCount = len(seeds)

	tenant, err := h.opts.Tenant(r)
	if err != nil {
		mapAndRespond(w, &evt, err)
		slog.Info("lineage forgotten: tenant rejected", "err", evt.Err)
		return
	}
	evt.Tenant = tenant

	res, runErr := h.svc.Forgotten(r.Context(), tenant, seeds)
	if runErr != nil && !isWalkBoundsError(runErr) {
		mapAndRespond(w, &evt, runErr)
		slog.Error("lineage forgotten: internal", "tenant", tenant, "err", runErr)
		return
	}
	if runErr != nil {
		res.Truncated = true
	}
	writeJSON(w, http.StatusOK, res)
	slog.Info("lineage forgotten: ok",
		"tenant", tenant, "seeds", len(seeds),
		"candidates", len(res.Candidates), "truncated", res.Truncated)
}

func readForgottenBody(r *http.Request, maxBody int64) ([]byte, int, string) {
	if r.Body == nil {
		return nil, http.StatusBadRequest, "bad request"
	}
	if r.ContentLength > maxBody {
		return nil, http.StatusRequestEntityTooLarge, "request too large"
	}
	limited := io.LimitReader(r.Body, maxBody+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		return nil, http.StatusBadRequest, "bad request"
	}
	if int64(len(body)) > maxBody {
		return nil, http.StatusRequestEntityTooLarge, "request too large"
	}
	if len(body) == 0 {
		return nil, http.StatusBadRequest, "bad request"
	}
	return body, 0, ""
}

func parseForgottenSeeds(body []byte) ([]ForgottenSeed, bool) {
	var req forgottenRequestWire
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return nil, false
	}
	if len(req.Seeds) == 0 {
		return nil, false
	}
	seeds := make([]ForgottenSeed, len(req.Seeds))
	for i, s := range req.Seeds {
		seed := ForgottenSeed{RowHash: s.RowHash, ResultID: ResultID(s.ResultID)}
		if err := validateForgottenSeed(seed); err != nil {
			return nil, false
		}
		seeds[i] = seed
	}
	return seeds, true
}

func mapAndRespond(w http.ResponseWriter, evt *QueryAuditEvent, err error) {
	status, message := sanitiseError(err)
	evt.Err = message
	respondError(w, status, message)
}

func sanitiseError(err error) (int, string) {
	switch {
	case errors.Is(err, ErrUnauthorised):
		return http.StatusUnauthorized, "unauthorised"
	case errors.Is(err, ErrInvalidTenant),
		errors.Is(err, ErrInvalidResultID),
		errors.Is(err, ErrInvalidRowHash),
		errors.Is(err, ErrInvalidWalkOption):
		return http.StatusBadRequest, "bad request"
	case errors.Is(err, ErrLineageRequired):
		return http.StatusForbidden, "lineage required"
	default:
		return http.StatusInternalServerError, "internal"
	}
}

func respondError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	body := map[string]string{"error": message}
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("lineage handler: encode error", "err", err)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Error("lineage handler: encode response", "err", err)
	}
}
