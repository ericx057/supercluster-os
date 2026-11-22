package gateway

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func signRS256(t *testing.T, key *rsa.PrivateKey, header, payload map[string]any) string {
	t.Helper()
	hb, _ := json.Marshal(header)
	pb, _ := json.Marshal(payload)
	enc := base64.RawURLEncoding
	signing := enc.EncodeToString(hb) + "." + enc.EncodeToString(pb)
	sum := sha256.Sum256([]byte(signing))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return signing + "." + enc.EncodeToString(sig)
}

type staticJWKS struct {
	kid string
	key *rsa.PublicKey
}

func (s staticJWKS) KeyByKID(kid string) (any, string, error) {
	if kid != s.kid {
		return nil, "", errors.New("kid not found")
	}
	return s.key, "RS256", nil
}

func newTestVerifier(t *testing.T) (*JWKSVerifier, *rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa generate: %v", err)
	}
	jwks := staticJWKS{kid: "kid-1", key: &key.PublicKey}
	v := &JWKSVerifier{
		Keys:     jwks,
		Issuer:   "https://idp.example.com/",
		Audience: "gateway",
		Skew:     30 * time.Second,
		Now:      func() time.Time { return time.Unix(1_700_000_000, 0) },
	}
	return v, key, jwks.kid
}

func validHeader(kid string) map[string]any {
	return map[string]any{"alg": "RS256", "kid": kid, "typ": "JWT"}
}

func validPayload(now func() time.Time) map[string]any {
	t := now()
	return map[string]any{
		"iss": "https://idp.example.com/",
		"aud": "gateway",
		"sub": "alice@example.com",
		"exp": t.Add(5 * time.Minute).Unix(),
		"iat": t.Add(-1 * time.Minute).Unix(),
		"nbf": t.Add(-1 * time.Minute).Unix(),
	}
}

func TestGatewayOIDC_VerifyHappyPath(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	tok := signRS256(t, key, validHeader(kid), validPayload(v.Now))
	p, err := v.Verify(nil, tok) //nolint:staticcheck // context unused in impl
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Subject != "alice@example.com" {
		t.Fatalf("subject=%q", p.Subject)
	}
	if p.SAN != "" {
		t.Fatalf("SAN should be empty (filled by Authenticator): %q", p.SAN)
	}
}

func TestVerify_PopulatesTenantClaim(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["tenant"] = "acme"
	tok := signRS256(t, key, validHeader(kid), pl)
	p, err := v.Verify(nil, tok) //nolint:staticcheck // context unused in impl
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if p.Tenant != "acme" {
		t.Fatalf("tenant claim not carried: %q", p.Tenant)
	}
}

func TestGatewayOIDC_NilKeysRejects(t *testing.T) {
	v := &JWKSVerifier{}
	_, err := v.Verify(nil, "a.b.c")
	if err == nil {
		t.Fatal("expected error for nil Keys")
	}
}

func TestGatewayOIDC_NotThreeSegments(t *testing.T) {
	v, _, _ := newTestVerifier(t)
	_, err := v.Verify(nil, "onlyone")
	if !errors.Is(err, ErrTokenMalformed) {
		t.Fatalf("err=%v, want ErrTokenMalformed", err)
	}
}

func TestGatewayOIDC_BadBase64Header(t *testing.T) {
	v, _, _ := newTestVerifier(t)
	_, err := v.Verify(nil, "!!!.aGVsbG8.aGVsbG8")
	if !errors.Is(err, ErrTokenMalformed) {
		t.Fatalf("err=%v, want ErrTokenMalformed", err)
	}
}

func TestGatewayOIDC_AlgNoneRejected(t *testing.T) {
	v, _, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hdr["alg"] = "none"
	hb, _ := json.Marshal(hdr)
	pb, _ := json.Marshal(validPayload(v.Now))
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString(hb) + "." + enc.EncodeToString(pb) + "."
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenSignatureInvalid) {
		t.Fatalf("err=%v, want ErrTokenSignatureInvalid for alg=none", err)
	}
}

func TestGatewayOIDC_AlgEmptyRejected(t *testing.T) {
	v, _, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hdr["alg"] = ""
	hb, _ := json.Marshal(hdr)
	pb, _ := json.Marshal(validPayload(v.Now))
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString(hb) + "." + enc.EncodeToString(pb) + "."
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenSignatureInvalid) {
		t.Fatalf("err=%v, want ErrTokenSignatureInvalid for alg=\"\"", err)
	}
}

func TestGatewayOIDC_AlgHS256Rejected(t *testing.T) {
	v, _, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hdr["alg"] = "HS256"
	hb, _ := json.Marshal(hdr)
	pb, _ := json.Marshal(validPayload(v.Now))
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString(hb) + "." + enc.EncodeToString(pb) + "." + enc.EncodeToString([]byte("fakesig"))
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenAlgorithmRejected) {
		t.Fatalf("err=%v, want ErrTokenAlgorithmRejected", err)
	}
}

func TestGatewayOIDC_AlgES256Rejected(t *testing.T) {
	v, _, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hdr["alg"] = "ES256"
	hb, _ := json.Marshal(hdr)
	pb, _ := json.Marshal(validPayload(v.Now))
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString(hb) + "." + enc.EncodeToString(pb) + "." + enc.EncodeToString([]byte("fakesig"))
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenAlgorithmRejected) {
		t.Fatalf("err=%v, want ErrTokenAlgorithmRejected", err)
	}
}

func TestGatewayOIDC_UnknownKIDRejected(t *testing.T) {
	v, key, _ := newTestVerifier(t)
	tok := signRS256(t, key, validHeader("kid-unknown"), validPayload(v.Now))
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenKeyNotFound) {
		t.Fatalf("err=%v, want ErrTokenKeyNotFound", err)
	}
}

func TestGatewayOIDC_TamperedSignatureRejected(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	tok := signRS256(t, key, validHeader(kid), validPayload(v.Now))
	tampered := tok[:len(tok)-4] + "AAAA"
	_, err := v.Verify(nil, tampered)
	if !errors.Is(err, ErrTokenSignatureInvalid) {
		t.Fatalf("err=%v, want ErrTokenSignatureInvalid", err)
	}
}

func TestGatewayOIDC_ExpiredToken(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["exp"] = v.Now().Add(-1 * time.Hour).Unix()
	tok := signRS256(t, key, validHeader(kid), pl)
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("err=%v, want ErrTokenExpired", err)
	}
}

func TestGatewayOIDC_AcceptsTokenWithinSkew(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["exp"] = v.Now().Add(-10 * time.Second).Unix()
	tok := signRS256(t, key, validHeader(kid), pl)
	if _, err := v.Verify(nil, tok); err != nil {
		t.Fatalf("Verify within skew: %v", err)
	}
}

func TestGatewayOIDC_NbfInFuture(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["nbf"] = v.Now().Add(2 * time.Minute).Unix()
	tok := signRS256(t, key, validHeader(kid), pl)
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenNotYetValid) {
		t.Fatalf("err=%v, want ErrTokenNotYetValid", err)
	}
}

func TestGatewayOIDC_IssuerMismatch(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["iss"] = "https://attacker.example.com/"
	tok := signRS256(t, key, validHeader(kid), pl)
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenIssuerMismatch) {
		t.Fatalf("err=%v, want ErrTokenIssuerMismatch", err)
	}
}

func TestGatewayOIDC_AudienceMismatch(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["aud"] = "different-svc"
	tok := signRS256(t, key, validHeader(kid), pl)
	_, err := v.Verify(nil, tok)
	if !errors.Is(err, ErrTokenAudienceMismatch) {
		t.Fatalf("err=%v, want ErrTokenAudienceMismatch", err)
	}
}

func TestGatewayOIDC_AudienceAsStringSlice(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := validPayload(v.Now)
	pl["aud"] = []string{"other-svc", "gateway"}
	tok := signRS256(t, key, validHeader(kid), pl)
	if _, err := v.Verify(nil, tok); err != nil {
		t.Fatalf("Verify with []string aud: %v", err)
	}
}

func TestGatewayOIDC_AudienceAsAnySlice(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	pl := map[string]any{
		"iss": "https://idp.example.com/",
		"aud": []any{"other-svc", "gateway"},
		"sub": "alice@example.com",
		"exp": v.Now().Add(5 * time.Minute).Unix(),
		"nbf": v.Now().Add(-1 * time.Minute).Unix(),
	}
	tok := signRS256(t, key, validHeader(kid), pl)
	if _, err := v.Verify(nil, tok); err != nil {
		t.Fatalf("Verify with []any aud: %v", err)
	}
}

func makeJWKSBody(t *testing.T, kid string, key *rsa.PrivateKey) []byte {
	t.Helper()
	n := base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes())
	e := base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 0x01})
	body := map[string]any{
		"keys": []map[string]any{
			{"kty": "RSA", "kid": kid, "alg": "RS256", "use": "sig", "n": n, "e": e},
		},
	}
	b, _ := json.Marshal(body)
	return b
}

func TestHTTPJWKSProvider_ValidJWKSKeyByKID(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Write(makeJWKSBody(t, "kid-1", key))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)

	pub, alg, err := provider.KeyByKID("kid-1")
	if err != nil {
		t.Fatalf("KeyByKID: %v", err)
	}
	if alg != "RS256" {
		t.Fatalf("alg=%q want RS256", alg)
	}
	if pub == nil {
		t.Fatal("pub is nil")
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("hits=%d, want 1", n)
	}
	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("second KeyByKID: %v", err)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("hits=%d after cached call, want 1", n)
	}
}

func TestHTTPJWKSProvider_RedirectRefused(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	real := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(makeJWKSBody(t, "kid-1", key))
	}))
	defer real.Close()

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, real.URL, http.StatusFound)
	}))
	defer redirecting.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(redirecting.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if err == nil {
		t.Fatal("expected error when redirect refused")
	}
}

func TestHTTPJWKSProvider_Non2xxError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if err == nil {
		t.Fatal("expected error for non-2xx JWKS response")
	}
}

func TestHTTPJWKSProvider_ColdCacheFetchFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-x")
	if err == nil {
		t.Fatal("expected error on cold cache with fetch failure")
	}
}

func TestHTTPJWKSProvider_HasCachedKeys(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(makeJWKSBody(t, "kid-1", key))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	if provider.HasCachedKeys() {
		t.Fatal("should have no keys before first fetch")
	}
	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("KeyByKID: %v", err)
	}
	if !provider.HasCachedKeys() {
		t.Fatal("should have keys after successful fetch")
	}
}

func TestValidateOIDCRuntimeConfig_IssuerWithoutAudienceErrors(t *testing.T) {
	err := ValidateOIDCRuntimeConfig("https://idp.example.com/", "")
	if err == nil {
		t.Fatal("expected error when issuer set but audience empty")
	}
}

func TestValidateOIDCRuntimeConfig_BothSetIsNil(t *testing.T) {
	err := ValidateOIDCRuntimeConfig("https://idp.example.com/", "my-service")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateOIDCRuntimeConfig_BothEmptyIsNil(t *testing.T) {
	err := ValidateOIDCRuntimeConfig("", "")
	if err != nil {
		t.Fatalf("unexpected error when both empty: %v", err)
	}
}

func TestAudienceMatches_AnySlice_Match(t *testing.T) {
	if !audienceMatches([]any{"other", "gateway"}, "gateway") {
		t.Error("expected match for []any containing expected")
	}
}

func TestAudienceMatches_AnySlice_NoMatch2(t *testing.T) {
	if audienceMatches([]any{"other", "svc"}, "gateway") {
		t.Error("expected no match for []any not containing expected")
	}
}

func TestAudienceMatches_String_Match(t *testing.T) {
	if !audienceMatches("gateway", "gateway") {
		t.Error("expected match for exact string aud")
	}
}

func TestAudienceMatches_String_NoMatch(t *testing.T) {
	if audienceMatches("other-svc", "gateway") {
		t.Error("expected no match for wrong string aud")
	}
}

func TestAudienceMatches_AnySlice_NoMatch(t *testing.T) {
	if audienceMatches([]any{"other", "svc"}, "gateway") {
		t.Error("expected no match for []any not containing expected")
	}
}

func TestAudienceMatches_NilClaim_NoMatch(t *testing.T) {
	if audienceMatches(nil, "gateway") {
		t.Error("expected no match for nil aud claim")
	}
}

func TestGatewayOIDC_AlgMismatch_JWKSAlgDiffers(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa generate: %v", err)
	}
	conflictJWKS := &conflictAlgJWKS{kid: "kid-1", key: &key.PublicKey, alg: "ES256"}
	v := &JWKSVerifier{
		Keys:     conflictJWKS,
		Issuer:   "https://idp.example.com/",
		Audience: "gateway",
		Skew:     30 * time.Second,
		Now:      func() time.Time { return time.Unix(1_700_000_000, 0) },
	}
	tok := signRS256(t, key, validHeader("kid-1"), validPayload(v.Now))
	_, goterr := v.Verify(nil, tok)
	if !errors.Is(goterr, ErrTokenAlgorithmRejected) {
		t.Fatalf("err=%v, want ErrTokenAlgorithmRejected for JWKS alg mismatch", goterr)
	}
}

type conflictAlgJWKS struct {
	kid string
	key *rsa.PublicKey
	alg string
}

func (c *conflictAlgJWKS) KeyByKID(kid string) (any, string, error) {
	if kid != c.kid {
		return nil, "", errors.New("kid not found")
	}
	return c.key, c.alg, nil
}

func TestGatewayOIDC_NonRSAKeyType(t *testing.T) {
	nonRSAJWKS := &nonRSAKeyJWKS{kid: "kid-1"}
	v := &JWKSVerifier{
		Keys:     nonRSAJWKS,
		Issuer:   "https://idp.example.com/",
		Audience: "gateway",
		Skew:     30 * time.Second,
		Now:      func() time.Time { return time.Unix(1_700_000_000, 0) },
	}
	realKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	tok := signRS256(t, realKey, validHeader("kid-1"), validPayload(v.Now))
	_, goterr := v.Verify(nil, tok)
	if !errors.Is(goterr, ErrTokenAlgorithmRejected) {
		t.Fatalf("err=%v, want ErrTokenAlgorithmRejected for non-RSA key", goterr)
	}
}

type nonRSAKeyJWKS struct{ kid string }

func (n *nonRSAKeyJWKS) KeyByKID(kid string) (any, string, error) {
	if kid != n.kid {
		return nil, "", errors.New("kid not found")
	}
	return []byte("not-an-rsa-key"), "RS256", nil
}

func TestGatewayOIDC_BadPayloadBase64(t *testing.T) {
	v, _, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hb, _ := json.Marshal(hdr)
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString(hb) + ".!!!bad-payload.aGVsbG8"
	_, goterr := v.Verify(nil, tok)
	if !errors.Is(goterr, ErrTokenMalformed) {
		t.Fatalf("err=%v, want ErrTokenMalformed for bad payload base64", goterr)
	}
}

func TestGatewayOIDC_BadSignatureBase64(t *testing.T) {
	v, _, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hb, _ := json.Marshal(hdr)
	pb, _ := json.Marshal(validPayload(v.Now))
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString(hb) + "." + enc.EncodeToString(pb) + ".!!!bad-sig"
	_, goterr := v.Verify(nil, tok)
	if !errors.Is(goterr, ErrTokenMalformed) {
		t.Fatalf("err=%v, want ErrTokenMalformed for bad signature base64", goterr)
	}
}

func TestGatewayOIDC_BadHeaderJSON(t *testing.T) {
	v, _, _ := newTestVerifier(t)
	enc := base64.RawURLEncoding
	badHdr := enc.EncodeToString([]byte("not-json"))
	tok := badHdr + ".aGVsbG8.aGVsbG8"
	_, goterr := v.Verify(nil, tok)
	if !errors.Is(goterr, ErrTokenMalformed) {
		t.Fatalf("err=%v, want ErrTokenMalformed for bad header JSON", goterr)
	}
}

func TestGatewayOIDC_BadPayloadJSON(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	hdr := validHeader(kid)
	hb, _ := json.Marshal(hdr)
	enc := base64.RawURLEncoding
	badPayload := enc.EncodeToString([]byte("not-json-at-all"))
	signing := enc.EncodeToString(hb) + "." + badPayload
	sum := sha256.Sum256([]byte(signing))
	sig, _ := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	tok := signing + "." + enc.EncodeToString(sig)
	_, goterr := v.Verify(nil, tok)
	if !errors.Is(goterr, ErrTokenMalformed) {
		t.Fatalf("err=%v, want ErrTokenMalformed for bad payload JSON", goterr)
	}
}

func TestHTTPJWKSProvider_StaleCacheFallback(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var served atomic.Bool
	served.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if served.Load() {
			w.Write(makeJWKSBody(t, "kid-1", key))
		} else {
			http.Error(w, "gone", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	var nowNanos atomic.Int64
	nowNanos.Store(time.Unix(2_000_000_000, 0).UnixNano())
	now := func() time.Time { return time.Unix(0, nowNanos.Load()) }
	provider := NewHTTPJWKSProvider(srv.URL, 100*time.Millisecond, now)

	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("first KeyByKID: %v", err)
	}

	served.Store(false)
	nowNanos.Store(time.Unix(0, nowNanos.Load()).Add(1 * time.Hour).UnixNano())

	pub, alg, err := provider.KeyByKID("kid-1")
	if err != nil {
		t.Fatalf("stale cache fallback should succeed for known kid: %v", err)
	}
	if pub == nil {
		t.Error("expected non-nil public key from stale cache")
	}
	if alg != "RS256" {
		t.Errorf("expected alg=RS256 from stale cache, got %q", alg)
	}
}

func TestHTTPJWKSProvider_StaleCacheFallback_UnknownKid(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var served atomic.Bool
	served.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if served.Load() {
			w.Write(makeJWKSBody(t, "kid-1", key))
		} else {
			http.Error(w, "gone", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	var nowNanos atomic.Int64
	nowNanos.Store(time.Unix(2_000_000_000, 0).UnixNano())
	now := func() time.Time { return time.Unix(0, nowNanos.Load()) }
	provider := NewHTTPJWKSProvider(srv.URL, 100*time.Millisecond, now)

	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("first KeyByKID: %v", err)
	}

	served.Store(false)
	nowNanos.Store(time.Unix(0, nowNanos.Load()).Add(1 * time.Hour).UnixNano())

	_, _, err := provider.KeyByKID("kid-unknown")
	if err == nil {
		t.Fatal("expected error for unknown kid with failed refresh")
	}
}

func TestHTTPJWKSProvider_AfterRefreshKidNotFound(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(makeJWKSBody(t, "kid-other", key))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 0, now)

	_, _, err := provider.KeyByKID("kid-wanted")
	if err == nil {
		t.Fatal("expected error when kid not in JWKS after refresh")
	}
}

func TestHTTPJWKSProvider_ConcurrentRefreshCoalesced(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var hits atomic.Int32
	unblock := make(chan struct{})
	handlerReady := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		close(handlerReady)
		<-unblock
		w.Write(makeJWKSBody(t, "kid-1", key))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 0, now) // TTL=0 forces refresh every call

	results := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			wg.Done()
			_, _, err := provider.KeyByKID("kid-1")
			results <- err
		}()
	}

	wg.Wait()
	<-handlerReady
	close(unblock)

	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Errorf("goroutine %d: %v", i, err)
		}
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("expected exactly 1 HTTP hit for 2 concurrent callers (single-flight), got %d", n)
	}
}

func TestHTTPJWKSProvider_BadJSONBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("not-json"))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if err == nil {
		t.Fatal("expected error for bad JWKS JSON body")
	}
}

func TestHTTPJWKSProvider_NonRSAKeySkipped(t *testing.T) {
	ecJWKS := `{"keys":[{"kty":"EC","kid":"ec-kid","alg":"ES256","use":"sig","crv":"P-256","x":"abc","y":"def"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(ecJWKS))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("ec-kid")
	if err == nil {
		t.Fatal("expected error when kid's key type is not RSA (EC key skipped)")
	}
}

func TestHTTPJWKSProvider_BadNBase64(t *testing.T) {
	badNJWKS := `{"keys":[{"kty":"RSA","kid":"kid-1","alg":"RS256","n":"!!!invalid!!!","e":"AQAB"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(badNJWKS))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if err == nil {
		t.Fatal("expected error for invalid N base64 in JWKS entry")
	}
}

func TestHTTPJWKSProvider_BadEBase64(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	validN := base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes())
	badEJWKS := `{"keys":[{"kty":"RSA","kid":"kid-1","alg":"RS256","n":"` + validN + `","e":"!!!bad!!!"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(badEJWKS))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if err == nil {
		t.Fatal("expected error for invalid E base64 in JWKS entry")
	}
}

func TestHTTPJWKSProvider_MalformedURL(t *testing.T) {
	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider("http://\x00invalid", 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if err == nil {
		t.Fatal("expected error for malformed JWKS URL")
	}
}

func TestHTTPJWKSProvider_NetworkError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	defer ln.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider("http://"+ln.Addr().String(), 1*time.Hour, now)
	_, _, goterr := provider.KeyByKID("kid-1")
	if goterr == nil {
		t.Fatal("expected error for network-level JWKS failure")
	}
}

func TestHTTPJWKSProvider_BodyReadError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		buf := make([]byte, 4096)
		c.Read(buf)                                                        //nolint:errcheck // intentionally discard
		c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n")) //nolint:errcheck
		c.Close()
	}()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider("http://"+ln.Addr().String(), 1*time.Hour, now)
	_, _, goterr := provider.KeyByKID("kid-1")
	if goterr == nil {
		t.Fatal("expected error when body read is truncated")
	}
}

func TestHTTPJWKSProvider_DefaultAlgRS256(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	n := base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes())
	e := base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 0x01})
	noAlgJWKS := `{"keys":[{"kty":"RSA","kid":"kid-1","n":"` + n + `","e":"` + e + `"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(noAlgJWKS))
	}))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, alg, err := provider.KeyByKID("kid-1")
	if err != nil {
		t.Fatalf("KeyByKID: %v", err)
	}
	if alg != "RS256" {
		t.Errorf("expected default alg=RS256, got %q", alg)
	}
}

func serveJWKS(t *testing.T, kid string, nBytes, eBytes []byte) *httptest.Server {
	t.Helper()
	n := base64.RawURLEncoding.EncodeToString(nBytes)
	e := base64.RawURLEncoding.EncodeToString(eBytes)
	body := `{"keys":[{"kty":"RSA","kid":"` + kid + `","alg":"RS256","n":"` + n + `","e":"` + e + `"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	}))
	return srv
}

func bigIntBytes(x *big.Int) []byte { return x.Bytes() }

func TestJWKValidation_ESmallReject(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	e1 := bigIntBytes(big.NewInt(1))
	srv := serveJWKS(t, "kid-1", key.PublicKey.N.Bytes(), e1)
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if !errors.Is(err, ErrInvalidJWK) {
		t.Fatalf("expected ErrInvalidJWK for e=1, got: %v", err)
	}
}

func TestJWKValidation_ELessThan3Reject(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	e2 := bigIntBytes(big.NewInt(2))
	srv := serveJWKS(t, "kid-1", key.PublicKey.N.Bytes(), e2)
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if !errors.Is(err, ErrInvalidJWK) {
		t.Fatalf("expected ErrInvalidJWK for e=2, got: %v", err)
	}
}

func TestJWKValidation_EEvenLargeReject(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	eLarge := bigIntBytes(big.NewInt(65536))
	srv := serveJWKS(t, "kid-1", key.PublicKey.N.Bytes(), eLarge)
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if !errors.Is(err, ErrInvalidJWK) {
		t.Fatalf("expected ErrInvalidJWK for large even e, got: %v", err)
	}
}

func TestJWKValidation_EOverflowsIntReject(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	// Build an e value with 65 significant bits: 2^64 + 1 (odd, >63 bits).
	eHuge := new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), 64), big.NewInt(1))
	srv := serveJWKS(t, "kid-1", key.PublicKey.N.Bytes(), bigIntBytes(eHuge))
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if !errors.Is(err, ErrInvalidJWK) {
		t.Fatalf("expected ErrInvalidJWK for e overflowing int, got: %v", err)
	}
}

func TestJWKValidation_NTooSmallReject(t *testing.T) {
	smallN := new(big.Int).Lsh(big.NewInt(1), 255) // 2^255, so BitLen()==256
	e65537 := bigIntBytes(big.NewInt(65537))
	srv := serveJWKS(t, "kid-1", bigIntBytes(smallN), e65537)
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	_, _, err := provider.KeyByKID("kid-1")
	if !errors.Is(err, ErrInvalidJWK) {
		t.Fatalf("expected ErrInvalidJWK for 256-bit n, got: %v", err)
	}
}

func TestJWKValidation_ValidKey2048Accept(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	e65537 := bigIntBytes(big.NewInt(int64(key.PublicKey.E)))
	srv := serveJWKS(t, "kid-valid", key.PublicKey.N.Bytes(), e65537)
	defer srv.Close()

	now := func() time.Time { return time.Unix(2_000_000_000, 0) }
	provider := NewHTTPJWKSProvider(srv.URL, 1*time.Hour, now)
	pub, alg, err := provider.KeyByKID("kid-valid")
	if err != nil {
		t.Fatalf("expected valid 2048-bit key to be accepted: %v", err)
	}
	if alg != "RS256" {
		t.Errorf("expected alg=RS256, got %q", alg)
	}

	v := &JWKSVerifier{
		Keys:     provider,
		Issuer:   "https://idp.example.com/",
		Audience: "gateway",
		Skew:     30 * time.Second,
		Now:      now,
	}
	_ = pub
	tok := signRS256(t, key, validHeader("kid-valid"), map[string]any{
		"iss": "https://idp.example.com/",
		"aud": "gateway",
		"sub": "tester@example.com",
		"exp": now().Add(5 * time.Minute).Unix(),
		"iat": now().Add(-1 * time.Minute).Unix(),
		"nbf": now().Add(-1 * time.Minute).Unix(),
	})
	principal, verifyErr := v.Verify(nil, tok)
	if verifyErr != nil {
		t.Fatalf("expected valid token to verify: %v", verifyErr)
	}
	if principal.Subject != "tester@example.com" {
		t.Errorf("unexpected subject: %q", principal.Subject)
	}
}

func TestHTTPJWKSProvider_MaxStaleDenyPastCeiling(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var served atomic.Bool
	served.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if served.Load() {
			w.Write(makeJWKSBody(t, "kid-1", key))
		} else {
			http.Error(w, "gone", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	var nowNanos atomic.Int64
	t0 := time.Unix(3_000_000_000, 0)
	nowNanos.Store(t0.UnixNano())
	now := func() time.Time { return time.Unix(0, nowNanos.Load()) }

	const ttl = 100 * time.Millisecond
	const maxStale = 5 * time.Minute
	provider := NewHTTPJWKSProvider(srv.URL, ttl, now)
	provider.MaxStale = maxStale

	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("initial fetch: %v", err)
	}

	served.Store(false)

	nowNanos.Store(t0.Add(maxStale - time.Second).UnixNano())
	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("within MaxStale should serve from cache: %v", err)
	}

	nowNanos.Store(t0.Add(maxStale + time.Second).UnixNano())
	_, _, err := provider.KeyByKID("kid-1")
	if !errors.Is(err, ErrJWKSStale) {
		t.Fatalf("past MaxStale ceiling want ErrJWKSStale, got: %v", err)
	}
}

func TestHTTPJWKSProvider_MaxStaleZeroNoLimit(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var served atomic.Bool
	served.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if served.Load() {
			w.Write(makeJWKSBody(t, "kid-1", key))
		} else {
			http.Error(w, "gone", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	var nowNanos atomic.Int64
	t0 := time.Unix(3_000_000_000, 0)
	nowNanos.Store(t0.UnixNano())
	now := func() time.Time { return time.Unix(0, nowNanos.Load()) }

	provider := NewHTTPJWKSProvider(srv.URL, 100*time.Millisecond, now)

	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("initial fetch: %v", err)
	}

	served.Store(false)
	nowNanos.Store(t0.Add(100 * 365 * 24 * time.Hour).UnixNano())

	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("MaxStale==0 should serve forever from stale cache: %v", err)
	}
}

func TestHTTPJWKSProvider_NormalRefreshUnaffected(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(makeJWKSBody(t, "kid-1", key))
	}))
	defer srv.Close()

	var nowNanos atomic.Int64
	t0 := time.Unix(3_000_000_000, 0)
	nowNanos.Store(t0.UnixNano())
	now := func() time.Time { return time.Unix(0, nowNanos.Load()) }

	const ttl = 1 * time.Millisecond
	const maxStale = 1 * time.Second
	provider := NewHTTPJWKSProvider(srv.URL, ttl, now)
	provider.MaxStale = maxStale

	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("initial fetch: %v", err)
	}

	nowNanos.Store(t0.Add(10 * time.Minute).UnixNano())
	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("healthy refresh with tight MaxStale should succeed: %v", err)
	}
}

func TestVerify_RequireAgentIDRefusesTheOperatorPosture(t *testing.T) {
	for _, tt := range []struct {
		name     string
		require  bool
		agentID  string
		wantErr  bool
		wantHeld string
	}{
		{"flag off, no agent_id — the legacy operator posture", false, "", false, ""},
		{"flag ON, no agent_id — refused", true, "", true, ""},
		{"flag ON, agent_id present — unaffected", true, "agent-1", false, "agent-1"},
		{"flag off, agent_id present — unaffected", false, "agent-1", false, "agent-1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			v, key, kid := newTestVerifier(t)
			v.RequireAgentID = tt.require
			pl := validPayload(v.Now)
			if tt.agentID != "" {
				pl["agent_id"] = tt.agentID
				pl["agent_scope"] = []string{"crm"}
			}
			tok := signRS256(t, key, validHeader(kid), pl)
			p, err := v.Verify(nil, tok) //nolint:staticcheck // context unused in impl
			if tt.wantErr {
				if !errors.Is(err, ErrOperatorTokenRefused) {
					t.Fatalf("want ErrOperatorTokenRefused, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("verify: %v", err)
			}
			if p.AgentID != tt.wantHeld {
				t.Fatalf("AgentID = %q, want %q", p.AgentID, tt.wantHeld)
			}
		})
	}
}

func TestHTTPJWKSProvider_UnknownKidRefetchRateLimited(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	var hits atomic.Int32
	var kid atomic.Value
	kid.Store("kid-1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Write(makeJWKSBody(t, kid.Load().(string), key))
	}))
	defer srv.Close()

	cur := time.Unix(2_000_000_000, 0)
	provider := NewHTTPJWKSProvider(srv.URL, 24*time.Hour, func() time.Time { return cur })
	if _, _, err := provider.KeyByKID("kid-1"); err != nil {
		t.Fatalf("warm: %v", err)
	}
	for i := 0; i < 50; i++ {
		if _, _, err := provider.KeyByKID(fmt.Sprintf("rand-%d", i)); err == nil {
			t.Fatal("unknown kid resolved")
		}
	}
	if n := hits.Load(); n != 2 {
		t.Fatalf("hits=%d after burst, want 2 (warm + one refetch)", n)
	}

	kid.Store("kid-2")
	cur = cur.Add(unknownKidRefetchWindow + time.Second)
	if _, _, err := provider.KeyByKID("kid-2"); err != nil {
		t.Fatalf("rotated key not picked up: %v", err)
	}
}

func TestVerifyParsesOwner(t *testing.T) {
	for _, tc := range []struct {
		name, owner string
		agent       bool
		wantErr     bool
	}{
		{"owned agent", "usr_1", true, false},
		{"unowned agent", "", true, false},
		{"owner without agent_id", "usr_1", false, true},
		{"hyphenated uuid owner", "123e4567-e89b-12d3-a456-426614174000", true, true},
		{"opaque hex owner", "123e4567e89b12d3a456426614174000", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, key, kid := newTestVerifier(t)
			pl := validPayload(v.Now)
			pl["tenant"] = "acme"
			if tc.agent {
				pl["agent_id"] = "agent-1"
				pl["agent_scope"] = []string{"crm"}
			}
			if tc.owner != "" {
				pl["agent_owner"] = tc.owner
			}
			p, err := v.Verify(nil, signRS256(t, key, validHeader(kid), pl)) //nolint:staticcheck // context unused in impl
			if tc.wantErr {
				if !errors.Is(err, ErrTokenMalformed) {
					t.Fatalf("want ErrTokenMalformed, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if p.Owner != tc.owner {
				t.Fatalf("Owner = %q, want %q", p.Owner, tc.owner)
			}
			ap, err := AgentPrincipal(p, "acme")
			if err != nil {
				t.Fatal(err)
			}
			if ap.Owner != tc.owner {
				t.Fatalf("agent.Principal.Owner = %q, want %q", ap.Owner, tc.owner)
			}
		})
	}
}

func TestJWKSVerifierRequireOwner(t *testing.T) {
	for _, tc := range []struct {
		name         string
		require      bool
		agent        bool
		owner        string
		wantRequired bool
	}{
		{"on, agent without owner is refused", true, true, "", true},
		{"on, agent with owner is admitted", true, true, "usr_1", false},
		{"on, operator token is unaffected", true, false, "", false},
		{"off, ownerless agent is admitted", false, true, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, key, kid := newTestVerifier(t)
			v.RequireOwner = tc.require
			pl := validPayload(v.Now)
			if tc.agent {
				pl["agent_id"] = "agent-1"
				pl["agent_scope"] = []string{"crm"}
			}
			if tc.owner != "" {
				pl["agent_owner"] = tc.owner
			}
			_, err := v.Verify(nil, signRS256(t, key, validHeader(kid), pl)) //nolint:staticcheck // context unused in impl
			if tc.wantRequired {
				if !errors.Is(err, ErrOwnerRequired) {
					t.Fatalf("want ErrOwnerRequired, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("verify: %v", err)
			}
		})
	}
}

func TestJWKSVerifierRequireOwner_Subagent(t *testing.T) {
	for _, tc := range []struct {
		name         string
		owner        string
		wantRequired bool
	}{
		{"subagent without owner is refused", "", true},
		{"subagent with owner is admitted", "usr_1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, key, kid := newTestVerifier(t)
			v.AcceptDelegation = true
			v.RequireOwner = true
			pl := childPayload(v.Now)
			if tc.owner != "" {
				pl["agent_owner"] = tc.owner
			}
			p, err := v.Verify(context.Background(), signRS256(t, key, validHeader(kid), pl))
			if tc.wantRequired {
				if !errors.Is(err, ErrOwnerRequired) {
					t.Fatalf("want ErrOwnerRequired, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("verify: %v", err)
			}
			if p.Owner != tc.owner || p.ParentAgentID == "" {
				t.Fatalf("owner/lineage not carried: %+v", p)
			}
		})
	}
}
