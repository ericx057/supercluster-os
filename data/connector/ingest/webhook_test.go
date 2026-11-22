package ingest

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

type tokenVerifier struct{ want string }

func (v tokenVerifier) Verify(r *http.Request) error {
	if r.Header.Get("X-Goog-Channel-Token") != v.want {
		return errUnauthorizedWebhook
	}
	return nil
}

func TestWebhook_ValidSignalsPull(t *testing.T) {
	h := NewWebhookHandler(tokenVerifier{want: "secret"})
	req := httptest.NewRequest("POST", "/wh", nil)
	req.Header.Set("X-Goog-Channel-Token", "secret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	select {
	case <-h.Signals():
	default:
		t.Fatal("valid webhook did not signal a pull")
	}
}

func TestWebhook_TamperedRejectedNoSignal(t *testing.T) {
	h := NewWebhookHandler(tokenVerifier{want: "secret"})
	req := httptest.NewRequest("POST", "/wh", nil)
	req.Header.Set("X-Goog-Channel-Token", "wrong")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	select {
	case <-h.Signals():
		t.Fatal("tampered webhook must not signal a pull")
	default:
	}
}

func TestWebhook_DoubleDeliveryCoalesces(t *testing.T) {
	h := NewWebhookHandler(tokenVerifier{want: "secret"})
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest("POST", "/wh", nil)
		req.Header.Set("X-Goog-Channel-Token", "secret")
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	<-h.Signals()
	select {
	case <-h.Signals():
		t.Fatal("double-delivery must coalesce to a single pending signal")
	default:
	}
}
