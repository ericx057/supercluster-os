package zendesk

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
)

const maxWebhookBody = 1 << 20

const minWebhookSecretBytes = 16

// A capture still replays within the window: there is no nonce or seen-signature cache.
const maxWebhookSkew = 5 * time.Minute

// Signature is base64(HMAC-SHA256(timestamp + raw_body)). Fails closed on any missing, malformed or stale input.
type hmacVerifier struct {
	secret []byte
	now    func() time.Time
}

func NewHMACVerifier(secret []byte) ingest.Verifier {
	return NewHMACVerifierWithClock(secret, func() time.Time { return time.Now().UTC() })
}

func NewHMACVerifierWithClock(secret []byte, now func() time.Time) ingest.Verifier {
	return &hmacVerifier{secret: bytes.Clone(secret), now: now}
}

func (v *hmacVerifier) Verify(r *http.Request) error {
	if len(v.secret) < minWebhookSecretBytes {
		return core.New(core.PERMISSION_DENIED, "zendesk_webhook_invalid_secret")
	}
	sig := r.Header.Get("X-Zendesk-Webhook-Signature")
	ts := r.Header.Get("X-Zendesk-Webhook-Signature-Timestamp")
	if sig == "" || ts == "" {
		return core.New(core.PERMISSION_DENIED, "zendesk_webhook_missing_signature")
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxWebhookBody))
	if err != nil {
		return core.Wrap(core.PERMISSION_DENIED, err)
	}
	r.Body = io.NopCloser(bytes.NewReader(body)) // Restore for any downstream reader.
	mac := hmac.New(sha256.New, v.secret)
	mac.Write([]byte(ts))
	mac.Write(body)
	want := mac.Sum(nil)
	got, derr := base64.StdEncoding.DecodeString(sig)
	if derr != nil || !hmac.Equal(got, want) {
		return core.New(core.PERMISSION_DENIED, "zendesk_webhook_bad_signature")
	}
	// The timestamp is part of the HMAC, so a replay carries an old ts.
	parsed, terr := time.Parse(time.RFC3339, ts)
	if terr != nil {
		return core.New(core.PERMISSION_DENIED, "zendesk_webhook_bad_timestamp")
	}
	if skew := v.now().Sub(parsed); skew > maxWebhookSkew || skew < -maxWebhookSkew {
		return core.New(core.PERMISSION_DENIED, "zendesk_webhook_stale_timestamp")
	}
	return nil
}
