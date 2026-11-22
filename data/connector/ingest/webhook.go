package ingest

import (
	"net/http"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var errUnauthorizedWebhook = core.New(core.PERMISSION_DENIED, "ingest_webhook_unauthorized")

type Verifier interface {
	Verify(r *http.Request) error
}

type WebhookHandler struct {
	verify  Verifier
	signals chan struct{}
}

func NewWebhookHandler(v Verifier) *WebhookHandler {
	return &WebhookHandler{verify: v, signals: make(chan struct{}, 1)}
}

func (h *WebhookHandler) Signals() <-chan struct{} { return h.signals }

// ServeHTTP never reads the body: a verified webhook only triggers a re-pull (coalesced to one pending).
func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := h.verify.Verify(r); err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	select {
	case h.signals <- struct{}{}:
	default:
	}
	w.WriteHeader(http.StatusAccepted)
}
