package gateway

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

var (
	ErrTokenMalformed         = errors.New("oidc: token malformed")
	ErrTokenSignatureInvalid  = errors.New("oidc: token signature invalid")
	ErrTokenExpired           = errors.New("oidc: token expired")
	ErrTokenNotYetValid       = errors.New("oidc: token not yet valid")
	ErrTokenAudienceMismatch  = errors.New("oidc: token audience mismatch")
	ErrTokenIssuerMismatch    = errors.New("oidc: token issuer mismatch")
	ErrTokenKeyNotFound       = errors.New("oidc: signing key not found in JWKS")
	ErrTokenAlgorithmRejected = errors.New("oidc: token algorithm not allowed")
	// Operator posture comes from agent_id's absence, so on an agents-only gateway a
	// missing claim more likely means a broken claim mapping than a real operator.
	ErrOperatorTokenRefused = errors.New("oidc: token carries no agent_id and OIDC_REQUIRE_AGENT_ID is set")
	ErrInvalidJWK           = errors.New("oidc: invalid JWK key material")
	// Only the issuer that mints subagents checks a child's scope against its parent's, so
	// delegation claims from any other issuer are unverified.
	ErrDelegationRefused = errors.New("oidc: token carries delegation claims and OIDC_ACCEPT_DELEGATION is not set")
	// Fail-closed: tokens are denied until a refresh succeeds again.
	ErrJWKSStale = errors.New("oidc: JWKS cache exceeds max staleness ceiling")
)

// There is no server-side session: the token TTL is the session ceiling.
const MaxAgentTokenTTL = time.Hour

const (
	unknownKidRefetchWindow = 30 * time.Second
	jwksFetchTimeout        = 10 * time.Second
	maxJWKSBodyBytes        = 1 << 20
	minRSAModulusBits       = 2048
	minRSAExponent          = 3
	algRS256                = "RS256"
)

var (
	ErrAgentTokenNoExpiry   = errors.New("oidc: agent token missing exp")
	ErrAgentTokenNoIat      = errors.New("oidc: agent token missing iat")
	ErrAgentTokenTTLTooLong = errors.New("oidc: agent token ttl exceeds ceiling")
	ErrAgentTokenNoScope    = errors.New("oidc: agent token missing agent_scope")
	ErrOwnerRequired        = errors.New("oidc: agent token has no agent_owner and OIDC_REQUIRE_AGENT_OWNER is set")
)

type JWKSProvider interface {
	KeyByKID(kid string) (key any, alg string, err error)
}

// Nil Keys rejects every token.
type JWKSVerifier struct {
	Keys           JWKSProvider
	Issuer         string
	Audience       string
	RequireAgentID bool
	// Set it only when Issuer enforces that a child is narrower than its parent.
	AcceptDelegation bool
	// So a credential minted before owners existed cannot dodge per-owner revocation.
	RequireOwner bool
	Skew         time.Duration
	Now          func() time.Time
}

// An issuer without an audience would accept tokens minted for any audience by the same IdP.
func ValidateOIDCRuntimeConfig(issuer, audience string) error {
	if issuer != "" && audience == "" {
		return fmt.Errorf("oidc: audience must be set when an issuer is configured (else any audience is accepted)")
	}
	return nil
}

type jwtClaims struct {
	Iss string `json:"iss"`
	Aud any    `json:"aud"` // string or []string per RFC 7519
	Sub string `json:"sub"`
	Exp int64  `json:"exp"`
	Nbf int64  `json:"nbf"`
	Iat int64  `json:"iat"`

	Tenant string `json:"tenant"`

	JTI string `json:"jti"`
	// Empty AgentID means an operator token.
	AgentID        string   `json:"agent_id"`
	ParentWorkflow string   `json:"parent_workflow"`
	ScopeSources   []string `json:"agent_scope"`
	BudgetRPM      int      `json:"agent_budget_rpm"`
	BudgetCost     int64    `json:"agent_budget_cost"`
	Class          string   `json:"agent_class"`
	Owner          string   `json:"agent_owner"`

	// All absent on a directly issued agent.
	ParentAgentID   string `json:"parent_agent_id"`
	RootAgentID     string `json:"root_agent_id"`
	DelegationDepth int    `json:"delegation_depth"`
	// ParentJTI and RootJTI name the tokens the chain was derived from, so
	// revoking one token by JTI also refuses every child minted from it.
	ParentJTI string `json:"parent_jti"`
	RootJTI   string `json:"root_jti"`
}

// SAN is left empty; the Authenticator fills it from the peer certificate.
func (v *JWKSVerifier) Verify(_ context.Context, bearer string) (Principal, error) {
	if v == nil || v.Keys == nil {
		return Principal{}, fmt.Errorf("%w: verifier not configured", ErrTokenMalformed)
	}
	parts := strings.Split(bearer, ".")
	if len(parts) != 3 {
		return Principal{}, fmt.Errorf("%w: expected 3 segments", ErrTokenMalformed)
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: header b64: %v", ErrTokenMalformed, err)
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return Principal{}, fmt.Errorf("%w: header json: %v", ErrTokenMalformed, err)
	}
	// Reject "none" up front; other unsupported algs surface as ErrTokenAlgorithmRejected.
	if header.Alg == "" || strings.EqualFold(header.Alg, "none") {
		return Principal{}, fmt.Errorf("%w: alg=%q", ErrTokenSignatureInvalid, header.Alg)
	}
	if header.Alg != algRS256 {
		return Principal{}, fmt.Errorf("%w: alg=%q", ErrTokenAlgorithmRejected, header.Alg)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: payload b64: %v", ErrTokenMalformed, err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: signature b64: %v", ErrTokenMalformed, err)
	}

	keyAny, keyAlg, err := v.Keys.KeyByKID(header.Kid)
	if err != nil {
		return Principal{}, fmt.Errorf("%w: kid=%q: %v", ErrTokenKeyNotFound, header.Kid, err)
	}
	if keyAlg != "" && keyAlg != header.Alg {
		return Principal{}, fmt.Errorf("%w: header.alg=%q jwks.alg=%q", ErrTokenAlgorithmRejected, header.Alg, keyAlg)
	}
	pub, ok := keyAny.(*rsa.PublicKey)
	if !ok {
		return Principal{}, fmt.Errorf("%w: key kind %T", ErrTokenAlgorithmRejected, keyAny)
	}

	signingInput := parts[0] + "." + parts[1]
	sum := sha256.Sum256([]byte(signingInput))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, sum[:], sigBytes); err != nil {
		return Principal{}, fmt.Errorf("%w: %v", ErrTokenSignatureInvalid, err)
	}

	var claims jwtClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return Principal{}, fmt.Errorf("%w: payload json: %v", ErrTokenMalformed, err)
	}
	now := v.Now()
	if claims.Exp != 0 {
		exp := time.Unix(claims.Exp, 0)
		if now.After(exp.Add(v.Skew)) {
			return Principal{}, ErrTokenExpired
		}
	}
	if claims.Nbf != 0 {
		nbf := time.Unix(claims.Nbf, 0)
		if now.Before(nbf.Add(-v.Skew)) {
			return Principal{}, ErrTokenNotYetValid
		}
	}
	if v.Issuer != "" && claims.Iss != v.Issuer {
		return Principal{}, fmt.Errorf("%w: got=%q want=%q", ErrTokenIssuerMismatch, claims.Iss, v.Issuer)
	}
	if v.Audience != "" {
		if !audienceMatches(claims.Aud, v.Audience) {
			return Principal{}, fmt.Errorf("%w: got=%v want=%q", ErrTokenAudienceMismatch, claims.Aud, v.Audience)
		}
	}

	if err := validateAgentClaims(claims); err != nil {
		return Principal{}, err
	}
	if claims.ParentAgentID != "" && !v.AcceptDelegation {
		return Principal{}, ErrDelegationRefused
	}
	// An absent agent_id grants operator posture: All scope, no TTL ceiling, no query floor.
	// A broken claim mapping would silently make every agent an unscoped operator.
	if v.RequireAgentID && claims.AgentID == "" {
		return Principal{}, ErrOperatorTokenRefused
	}
	if v.RequireOwner && claims.AgentID != "" && claims.Owner == "" {
		return Principal{}, ErrOwnerRequired
	}
	return principalFromClaims(claims), nil
}

// encoding/json yields only string or []any for aud, never []string.
func audienceMatches(claim any, expected string) bool {
	switch v := claim.(type) {
	case string:
		return v == expected
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == expected {
				return true
			}
		}
	}
	return false
}

// A token without agent_id is an operator token and may not carry delegation claims. One
// with agent_id needs iat, exp within the ceiling, a non-empty scope and a consistent lineage.
func validateAgentClaims(c jwtClaims) error {
	if err := agent.ValidateLineage(c.AgentID, c.ParentAgentID, c.RootAgentID, c.ParentWorkflow, c.DelegationDepth); err != nil {
		return fmt.Errorf("%w: %v", ErrTokenMalformed, err)
	}
	if c.AgentID == "" {
		// An owner on a non-agent token would give an operator token a user's identity.
		if c.Owner != "" {
			return fmt.Errorf("%w: agent_owner on a token with no agent_id", ErrTokenMalformed)
		}
		return nil
	}
	// The owner is the revocation key verbatim and the audit scanner rejects hyphenated
	// UUIDs, so an owner OpaqueID would rewrite must fail here.
	if c.Owner != "" && agent.OpaqueID(c.Owner) != c.Owner {
		return fmt.Errorf("%w: agent_owner must be an opaque id, not a hyphenated uuid", ErrTokenMalformed)
	}
	if c.ParentAgentID != "" && (c.ParentJTI == "" || c.RootJTI == "") {
		return fmt.Errorf("%w: a subagent token must name its parent and root token ids", ErrTokenMalformed)
	}
	if c.Exp == 0 {
		return ErrAgentTokenNoExpiry
	}
	if c.Iat == 0 {
		return ErrAgentTokenNoIat
	}
	if time.Unix(c.Exp, 0).Sub(time.Unix(c.Iat, 0)) > MaxAgentTokenTTL {
		return ErrAgentTokenTTLTooLong
	}
	if len(c.ScopeSources) == 0 {
		return ErrAgentTokenNoScope
	}
	return nil
}

func principalFromClaims(c jwtClaims) Principal {
	return Principal{
		Subject: c.Sub, Tenant: c.Tenant,
		AgentID: c.AgentID, ParentWorkflow: c.ParentWorkflow, JTI: c.JTI,
		IssuedAt:     unixOrZero(c.Iat),
		ExpiresAt:    unixOrZero(c.Exp),
		ScopeSources: append([]string(nil), c.ScopeSources...),
		BudgetRPM:    c.BudgetRPM, BudgetCost: c.BudgetCost, Class: c.Class, Owner: c.Owner,
		ParentAgentID: c.ParentAgentID, RootAgentID: c.RootAgentID, DelegationDepth: c.DelegationDepth,
		ParentJTI: c.ParentJTI, RootJTI: c.RootJTI,
	}
}

// Zero stays zero: operator tokens need no iat or exp.
func unixOrZero(seconds int64) time.Time {
	if seconds == 0 {
		return time.Time{}
	}
	return time.Unix(seconds, 0).UTC()
}

// Refreshes past TTL or on an unknown kid. Past MaxStale since the last successful refresh,
// KeyByKID fails closed so an outage cannot defeat key revocation; 0 disables the ceiling.
type HTTPJWKSProvider struct {
	URL      string
	TTL      time.Duration
	MaxStale time.Duration
	Now      func() time.Time
	Client   *http.Client

	mu            sync.Mutex
	keys          map[string]rsaJWK
	fetchedAt     time.Time
	lastSuccessAt time.Time
	refreshing    *jwksRefresh
	lastMissAt    time.Time
}

// Concurrent cache misses wait on one in-flight fetch instead of stampeding the IdP.
type jwksRefresh struct {
	done chan struct{}
	err  error
}

type rsaJWK struct {
	Public *rsa.PublicKey
	Alg    string
}

// The default client times out after jwksFetchTimeout and refuses redirects.
func NewHTTPJWKSProvider(jwksURL string, ttl time.Duration, now func() time.Time) *HTTPJWKSProvider {
	return &HTTPJWKSProvider{
		URL: jwksURL,
		TTL: ttl,
		Now: now,
		Client: &http.Client{
			Timeout: jwksFetchTimeout,
			// A 3xx must not redirect the fetch to a host serving forged keys; doRefresh rejects non-2xx.
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// On refresh failure cached keys are served up to MaxStale; an empty cache fails hard.
func (p *HTTPJWKSProvider) KeyByKID(kid string) (any, string, error) {
	p.mu.Lock()
	cached, cachedFound := p.keys[kid]
	cacheFresh := p.Now().Sub(p.fetchedAt) < p.TTL
	cacheEmpty := len(p.keys) == 0
	if cacheFresh && !cachedFound && !cacheEmpty {
		// Unknown kid on a fresh cache: allow one refetch per window so
		// unauthenticated callers cannot drive IdP traffic.
		now := p.Now()
		if now.Sub(p.lastMissAt) < unknownKidRefetchWindow {
			p.mu.Unlock()
			return nil, "", fmt.Errorf("kid %q not in JWKS", kid)
		}
		p.lastMissAt = now
	}
	p.mu.Unlock()
	if cachedFound && cacheFresh {
		return cached.Public, cached.Alg, nil
	}
	if err := p.refresh(); err != nil {
		// An empty cache must hard-fail so callers see the JWKS issue.
		if cacheEmpty {
			return nil, "", err
		}
		p.mu.Lock()
		lastSuccess := p.lastSuccessAt
		maxStale := p.MaxStale
		staleKey, staleFound := p.keys[kid]
		p.mu.Unlock()

		now := p.Now()
		age := now.Sub(lastSuccess)
		slog.Warn("oidc: JWKS refresh failed; serving from stale cache",
			"kid", kid,
			"staleness_age", age.String(),
			"max_stale", maxStale.String(),
			"err", err,
		)

		if maxStale > 0 && age > maxStale {
			return nil, "", fmt.Errorf("%w: age=%s max=%s", ErrJWKSStale, age, maxStale)
		}

		if staleFound {
			return staleKey.Public, staleKey.Alg, nil
		}
		return nil, "", err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	k, ok := p.keys[kid]
	if !ok {
		return nil, "", fmt.Errorf("kid %q not in JWKS", kid)
	}
	return k.Public, k.Alg, nil
}

// A missing kid still counts as reachable; an empty cache means no refresh ever succeeded.
func (p *HTTPJWKSProvider) HasCachedKeys() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.keys) > 0
}

func (p *HTTPJWKSProvider) refresh() error {
	p.mu.Lock()
	if inflight := p.refreshing; inflight != nil {
		p.mu.Unlock()
		<-inflight.done
		return inflight.err
	}
	own := &jwksRefresh{done: make(chan struct{})}
	p.refreshing = own
	p.mu.Unlock()

	// Wake waiters even on panic, or every later caller deadlocks on done.
	defer func() {
		p.mu.Lock()
		p.refreshing = nil
		p.mu.Unlock()
		close(own.done)
	}()

	own.err = p.doRefresh()
	return own.err
}

// Errors keep the previous cache.
func (p *HTTPJWKSProvider) doRefresh() error {
	ctx, cancel := context.WithTimeout(context.Background(), jwksFetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL, nil)
	if err != nil {
		return fmt.Errorf("oidc: jwks request: %w", err)
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return fmt.Errorf("oidc: jwks fetch: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("oidc: jwks status=%d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes))
	if err != nil {
		return fmt.Errorf("oidc: jwks read: %w", err)
	}
	var doc struct {
		Keys []struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			Alg string `json:"alg"`
			Use string `json:"use"`
			N   string `json:"n"`
			E   string `json:"e"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return fmt.Errorf("oidc: jwks parse: %w", err)
	}
	parsed := make(map[string]rsaJWK, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kty != "RSA" {
			continue
		}
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return fmt.Errorf("oidc: jwks kid=%q n: %w", k.Kid, err)
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return fmt.Errorf("oidc: jwks kid=%q e: %w", k.Kid, err)
		}
		modulus := new(big.Int).SetBytes(nBytes)
		exponent := new(big.Int).SetBytes(eBytes)

		// e=1 means no exponentiation; e=2 is even.
		if exponent.Cmp(big.NewInt(minRSAExponent)) < 0 {
			return fmt.Errorf("%w: kid=%q e=%s is less than 3", ErrInvalidJWK, k.Kid, exponent)
		}
		if exponent.Bit(0) == 0 {
			return fmt.Errorf("%w: kid=%q e=%s is even", ErrInvalidJWK, k.Kid, exponent)
		}
		// BitLen()>63 would overflow int64 silently.
		if exponent.BitLen() > 63 {
			return fmt.Errorf("%w: kid=%q e overflows int (BitLen=%d)", ErrInvalidJWK, k.Kid, exponent.BitLen())
		}
		if modulus.BitLen() < minRSAModulusBits {
			return fmt.Errorf("%w: kid=%q n.BitLen()=%d < 2048", ErrInvalidJWK, k.Kid, modulus.BitLen())
		}

		pub := &rsa.PublicKey{
			N: modulus,
			E: int(exponent.Int64()),
		}
		alg := k.Alg
		if alg == "" {
			alg = algRS256
		}
		parsed[k.Kid] = rsaJWK{Public: pub, Alg: alg}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys = parsed
	now := p.Now()
	p.fetchedAt = now
	p.lastSuccessAt = now
	return nil
}
