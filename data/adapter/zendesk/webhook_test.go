package zendesk

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
)

func sign(secret []byte, ts, body string) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(ts + body))
	return base64.StdEncoding.EncodeToString(m.Sum(nil))
}

func signedZendeskReq(t *testing.T, secret []byte, ts string, body []byte) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	req.Header.Set("X-Zendesk-Webhook-Signature", sign(secret, ts, string(body)))
	req.Header.Set("X-Zendesk-Webhook-Signature-Timestamp", ts)
	return req
}

func TestHMACVerifier_KeyStrength(t *testing.T) {
	fixed := time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC)
	for _, n := range []int{0, 1, 15, 16, 24, 32} {
		secret := bytes.Repeat([]byte("s"), n)
		v := NewHMACVerifierWithClock(secret, func() time.Time { return fixed })
		err := v.Verify(signedZendeskReq(t, secret, fixed.Format(time.RFC3339), []byte(`{}`)))
		if (err == nil) != (n >= 16) {
			t.Errorf("key length %d: unexpected verification result: %v", n, err)
		}
	}
}

func TestHMACVerifier_CopiesSecret(t *testing.T) {
	secret := []byte("0123456789abcdef")
	original := bytes.Clone(secret)
	fixed := time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC)
	v := NewHMACVerifierWithClock(secret, func() time.Time { return fixed })
	secret[0] ^= 1
	if err := v.Verify(signedZendeskReq(t, original, fixed.Format(time.RFC3339), []byte(`{}`))); err != nil {
		t.Fatalf("caller mutation changed verifier: %v", err)
	}
	if err := v.Verify(signedZendeskReq(t, secret, fixed.Format(time.RFC3339), []byte(`{}`))); err == nil {
		t.Fatal("accepted mutated secret")
	}
}

func TestVerify_RejectsStaleTimestamp(t *testing.T) {
	secret := []byte("0123456789abcdef")
	fixed := time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC)
	v := NewHMACVerifierWithClock(secret, func() time.Time { return fixed })
	body := []byte(`{"ticket":1}`)
	staleTS := fixed.Add(-1 * time.Hour).Format(time.RFC3339)
	req := signedZendeskReq(t, secret, staleTS, body)
	if err := v.Verify(req); err == nil {
		t.Fatal("expected stale (replayed) timestamp to be rejected")
	}
}

func TestVerify_AcceptsFreshTimestamp(t *testing.T) {
	secret := []byte("0123456789abcdef")
	fixed := time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC)
	v := NewHMACVerifierWithClock(secret, func() time.Time { return fixed })
	body := []byte(`{"ticket":1}`)
	freshTS := fixed.Add(-30 * time.Second).Format(time.RFC3339)
	req := signedZendeskReq(t, secret, freshTS, body)
	if err := v.Verify(req); err != nil {
		t.Fatalf("expected fresh timestamp to pass: %v", err)
	}
}

func TestHMACVerifier_AcceptsValidRejectsTampered(t *testing.T) {
	secret := []byte("0123456789abcdef")
	v := NewHMACVerifierWithClock(secret, func() time.Time { return time.Date(2026, 6, 30, 9, 0, 0, 0, time.UTC) })
	body := `{"ticket":{"id":1}}`
	ts := "2026-06-30T09:00:00Z"

	req := httptest.NewRequest("POST", "/wh", strings.NewReader(body))
	req.Header.Set("X-Zendesk-Webhook-Signature", sign(secret, ts, body))
	req.Header.Set("X-Zendesk-Webhook-Signature-Timestamp", ts)
	if err := v.Verify(req); err != nil {
		t.Fatalf("valid sig rejected: %v", err)
	}

	bad := httptest.NewRequest("POST", "/wh", strings.NewReader(body))
	bad.Header.Set("X-Zendesk-Webhook-Signature", sign(secret, ts, "tampered"))
	bad.Header.Set("X-Zendesk-Webhook-Signature-Timestamp", ts)
	if err := v.Verify(bad); err == nil {
		t.Fatal("tampered sig must fail closed")
	}

	if err := v.Verify(httptest.NewRequest("POST", "/wh", strings.NewReader(body))); err == nil {
		t.Fatal("missing signature header must fail closed")
	}
}

func TestHMACVerifier_MissingTimestampFailsClosed(t *testing.T) {
	secret := []byte("0123456789abcdef")
	v := NewHMACVerifier(secret)
	body := `{"ticket":{"id":1}}`
	req := httptest.NewRequest("POST", "/wh", strings.NewReader(body))
	req.Header.Set("X-Zendesk-Webhook-Signature", sign(secret, "ts", body))
	if err := v.Verify(req); err == nil {
		t.Fatal("missing timestamp header must fail closed")
	}
}

func TestHMACVerifier_BadBase64SignatureFailsClosed(t *testing.T) {
	v := NewHMACVerifier([]byte("0123456789abcdef"))
	req := httptest.NewRequest("POST", "/wh", strings.NewReader("{}"))
	req.Header.Set("X-Zendesk-Webhook-Signature", "!!!not base64!!!")
	req.Header.Set("X-Zendesk-Webhook-Signature-Timestamp", "2026-06-30T09:00:00Z")
	if err := v.Verify(req); err == nil {
		t.Fatal("non-base64 signature must fail closed")
	}
}

func TestHMACVerifier_EndToEndWithWebhookHandler(t *testing.T) {
	secret := []byte("0123456789abcdef")
	h := ingest.NewWebhookHandler(NewHMACVerifierWithClock(secret, func() time.Time { return time.Date(2026, 6, 30, 9, 0, 0, 0, time.UTC) }))
	body := `{"ticket":{"id":1}}`
	ts := "2026-06-30T09:00:00Z"

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/wh", strings.NewReader(body))
	req.Header.Set("X-Zendesk-Webhook-Signature", sign(secret, ts, body))
	req.Header.Set("X-Zendesk-Webhook-Signature-Timestamp", ts)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("valid delivery code = %d, want 202", rec.Code)
	}
	select {
	case <-h.Signals():
	default:
		t.Fatal("valid delivery should enqueue a pull signal")
	}

	rec2 := httptest.NewRecorder()
	bad := httptest.NewRequest("POST", "/wh", strings.NewReader(body))
	bad.Header.Set("X-Zendesk-Webhook-Signature", sign(secret, ts, "tampered"))
	bad.Header.Set("X-Zendesk-Webhook-Signature-Timestamp", ts)
	h.ServeHTTP(rec2, bad)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("tampered delivery code = %d, want 401", rec2.Code)
	}
	select {
	case <-h.Signals():
		t.Fatal("tampered delivery must not signal")
	default:
	}
}
