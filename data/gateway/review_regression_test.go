package gateway

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/gateway/boot"
)

func TestHTTPJWKSProvider_IgnoresEncryptionKeys(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	nB64 := base64.RawURLEncoding.EncodeToString(key.N.Bytes())
	eB64 := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{
				{"kty": "RSA", "kid": "enc-key", "use": "enc", "n": nB64, "e": eB64},
				{"kty": "RSA", "kid": "sig-key", "use": "sig", "n": nB64, "e": eB64},
			},
		})
	}))
	defer srv.Close()

	p := NewHTTPJWKSProvider(srv.URL, time.Minute, time.Now)
	if _, _, err := p.KeyByKID("sig-key"); err != nil {
		t.Fatalf("expected sig-key to load, got %v", err)
	}
	if _, _, err := p.KeyByKID("enc-key"); err == nil {
		t.Fatal("expected enc-key to be ignored by JWKS provider")
	}
}

func TestJWKSVerifier_RejectsFutureIatAgentToken(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	futureIat := now.Add(24 * time.Hour)
	tok := signRS256(t, priv,
		map[string]any{"alg": "RS256", "kid": "kid-1"},
		map[string]any{
			"sub":         "a1",
			"tenant":      "acme",
			"agent_id":    "agent-1",
			"agent_scope": []string{"pg"},
			"iat":         futureIat.Unix(),
			"exp":         futureIat.Add(30 * time.Minute).Unix(),
		},
	)

	v := &JWKSVerifier{
		Keys: staticJWKS{kid: "kid-1", key: &priv.PublicKey},
		Now:  func() time.Time { return now },
	}
	if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ErrTokenNotYetValid) {
		t.Fatalf("Verify(future iat) err = %v, want ErrTokenNotYetValid", err)
	}
}

func TestAgentPrincipal_RejectsMismatchedOperatorTenant(t *testing.T) {
	_, err := AgentPrincipal(Principal{Tenant: "globex"}, "acme")
	if err == nil {
		t.Fatal("expected operator token with mismatched tenant to be denied")
	}
	if _, err := AgentPrincipal(Principal{Tenant: ""}, "acme"); err != nil {
		t.Fatalf("operator token with empty tenant should pass: %v", err)
	}
}

func TestValidateReplicaCeilings_RejectsZeroReplicas(t *testing.T) {
	if err := boot.ValidateReplicaCeilings(map[string]int{"rpm": 100}, 0); err == nil {
		t.Fatal("expected error for replicas=0")
	}
}
