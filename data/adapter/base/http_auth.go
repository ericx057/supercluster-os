package base

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

type AuthStrategy interface {
	Apply(ctx context.Context, req *http.Request) error
}

type AuthRegistry struct {
	mu  sync.RWMutex
	all map[string]AuthStrategy
}

func NewAuthRegistry() *AuthRegistry {
	return &AuthRegistry{all: make(map[string]AuthStrategy)}
}

func (r *AuthRegistry) Register(name string, s AuthStrategy) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.all[name] = s
}

func (r *AuthRegistry) Get(name string) (AuthStrategy, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.all[name]
	return s, ok
}

type BearerStrategy struct{ Token *Secret }

func (s *BearerStrategy) Apply(_ context.Context, r *http.Request) error {
	if s.Token.Empty() {
		return errors.New("http_auth_bearer_empty_token")
	}
	tok := s.Token.Bytes()
	defer wipe(tok)
	r.Header.Set("Authorization", "Bearer "+string(tok))
	return nil
}

type BasicStrategy struct {
	Username string
	Password *Secret
}

func (s *BasicStrategy) Apply(_ context.Context, r *http.Request) error {
	if s.Username == "" {
		return errors.New("http_auth_basic_empty_user")
	}
	pw := s.Password.Bytes()
	defer wipe(pw)
	creds := make([]byte, 0, len(s.Username)+1+len(pw))
	creds = append(creds, s.Username...)
	creds = append(creds, ':')
	creds = append(creds, pw...)
	r.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString(creds))
	wipe(creds)
	return nil
}

type APIKeyHeaderStrategy struct {
	HeaderName string
	Token      *Secret
}

func (s *APIKeyHeaderStrategy) Apply(_ context.Context, r *http.Request) error {
	if s.HeaderName == "" {
		return errors.New("http_auth_api_key_header_name_required")
	}
	tok := s.Token.Bytes()
	defer wipe(tok)
	r.Header.Set(s.HeaderName, string(tok))
	return nil
}

type APIKeyQueryStrategy struct {
	ParamName string
	Token     *Secret
}

func (s *APIKeyQueryStrategy) Apply(_ context.Context, r *http.Request) error {
	if s.ParamName == "" {
		return errors.New("http_auth_api_key_query_param_required")
	}
	tok := s.Token.Bytes()
	defer wipe(tok)
	q := r.URL.Query()
	q.Set(s.ParamName, string(tok))
	r.URL.RawQuery = q.Encode()
	return nil
}

type oAuthDriver interface {
	Do(ctx context.Context, req *http.Request) (*http.Response, error)
}

const oauthRefreshSkew = 30 * time.Second

// OAuthClientCredentialsStrategy refreshes single-flight oauthRefreshSkew before expiry and re-checks
// TokenURL against the AllowList on every fetch.
type OAuthClientCredentialsStrategy struct {
	TokenURL     string
	ClientID     string
	ClientSecret *Secret
	Driver       oAuthDriver
	AllowList    AllowList
	Clock        func() time.Time

	mu        sync.Mutex
	token     *Secret
	expiresAt time.Time
	flight    *oAuthFlight
}

type oAuthFlight struct {
	wg    sync.WaitGroup
	token *Secret
	err   error
}

func (s *OAuthClientCredentialsStrategy) Apply(ctx context.Context, r *http.Request) error {
	now := s.now()
	s.mu.Lock()
	if !s.token.Empty() && now.Before(s.expiresAt.Add(-oauthRefreshSkew)) {
		tok := s.token.Bytes()
		s.mu.Unlock()
		defer wipe(tok)
		r.Header.Set("Authorization", "Bearer "+string(tok))
		return nil
	}
	if s.flight != nil {
		f := s.flight
		s.mu.Unlock()
		f.wg.Wait()
		if f.err != nil {
			return f.err
		}
		tok := f.token.Bytes()
		defer wipe(tok)
		r.Header.Set("Authorization", "Bearer "+string(tok))
		return nil
	}
	f := &oAuthFlight{}
	f.wg.Add(1)
	s.flight = f
	s.mu.Unlock()

	tok, exp, err := s.fetchToken(ctx)
	s.mu.Lock()
	if err == nil {
		if s.token != nil {
			s.token.Zeroize()
		}
		s.token = tok
		s.expiresAt = exp
	}
	f.token = tok
	f.err = err
	s.flight = nil
	s.mu.Unlock()
	f.wg.Done()
	if err != nil {
		return err
	}
	plain := tok.Bytes()
	defer wipe(plain)
	r.Header.Set("Authorization", "Bearer "+string(plain))
	return nil
}

func (s *OAuthClientCredentialsStrategy) fetchToken(ctx context.Context) (*Secret, time.Time, error) {
	u, perr := url.Parse(s.TokenURL)
	if perr != nil {
		return nil, time.Time{}, errors.New("http_auth_oauth_token_url_parse")
	}
	if s.AllowList != nil {
		if ok, _ := s.AllowList.Allows(u.Hostname()); !ok {
			return nil, time.Time{}, errors.New("http_auth_oauth_token_url_not_allowed")
		}
	}
	secret := s.ClientSecret.Bytes()
	defer wipe(secret)
	body := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {s.ClientID},
		"client_secret": {string(secret)},
	}.Encode()
	r, err := http.NewRequestWithContext(ctx, "POST", s.TokenURL, strings.NewReader(body))
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("http_auth_oauth_token_request: %w", err)
	}
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Accept", "application/json")
	resp, err := s.Driver.Do(ctx, r)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("http_auth_oauth_token_transport: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, time.Time{}, errors.New("http_auth_oauth_token_fetch_failed")
	}
	// Cap the token response so a hostile endpoint cannot exhaust the heap.
	const maxOAuthBodyBytes = 64 << 10
	limited := io.LimitReader(resp.Body, maxOAuthBodyBytes+1)
	b, err := io.ReadAll(limited)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("http_auth_oauth_token_read: %w", err)
	}
	if int64(len(b)) > maxOAuthBodyBytes {
		return nil, time.Time{}, errors.New("http_auth_oauth_token_body_too_large")
	}
	var parsed struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(b, &parsed); err != nil {
		return nil, time.Time{}, errors.New("http_auth_oauth_token_decode")
	}
	if parsed.AccessToken == "" {
		return nil, time.Time{}, errors.New("http_auth_oauth_token_missing")
	}
	expIn := parsed.ExpiresIn
	if expIn <= 0 {
		expIn = 3600
	}
	tok := NewSecret(parsed.AccessToken)
	// Wipe the JSON buffer — it still holds the plaintext token.
	wipe(b)
	parsed.AccessToken = ""
	return tok, s.now().Add(time.Duration(expIn) * time.Second), nil
}

func (s *OAuthClientCredentialsStrategy) now() time.Time {
	if s.Clock != nil {
		return s.Clock()
	}
	return time.Now()
}

func (s *OAuthClientCredentialsStrategy) Zeroize() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.token.Zeroize()
	s.ClientSecret.Zeroize()
}

type SigV4Strategy struct {
	AccessKey string
	SecretKey *Secret
	Region    string
	Service   string
	Clock     func() time.Time
}

func (s *SigV4Strategy) Apply(_ context.Context, r *http.Request) error {
	if s.AccessKey == "" || s.SecretKey.Empty() || s.Region == "" || s.Service == "" {
		return errors.New("http_auth_sigv4_missing_param")
	}
	now := time.Now().UTC()
	if s.Clock != nil {
		now = s.Clock().UTC()
	}
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	r.Header.Set("X-Amz-Date", amzDate)
	if r.Host == "" {
		r.Host = r.URL.Host
	}
	var bodyBytes []byte
	if r.Body != nil {
		origBody := r.Body
		var err error
		bodyBytes, err = io.ReadAll(origBody)
		_ = origBody.Close()
		if err != nil {
			return fmt.Errorf("http_auth_sigv4_body_read: %w", err)
		}
		r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	}
	payloadHash := hashHex(bodyBytes)
	r.Header.Set("X-Amz-Content-Sha256", payloadHash)

	signedHeaders, canonicalHeaders := canonicalSignedHeaders(r)
	canonicalQuery := canonicalQueryString(r.URL.Query())
	canonicalURI := canonicalURIPath(r.URL.Path)
	canonicalReq := strings.Join([]string{
		r.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		"",
		signedHeaders,
		payloadHash,
	}, "\n")
	credentialScope := strings.Join([]string{dateStamp, s.Region, s.Service, "aws4_request"}, "/")
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		hashHex([]byte(canonicalReq)),
	}, "\n")
	signingKey := s.signingKey(dateStamp)
	defer wipe(signingKey)
	signature := hex.EncodeToString(hmacSha256(signingKey, []byte(stringToSign)))
	auth := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.AccessKey, credentialScope, signedHeaders, signature)
	r.Header.Set("Authorization", auth)
	return nil
}

func (s *SigV4Strategy) signingKey(dateStamp string) []byte {
	secret := s.SecretKey.Bytes()
	defer wipe(secret)
	prefix := make([]byte, 0, 4+len(secret))
	prefix = append(prefix, []byte("AWS4")...)
	prefix = append(prefix, secret...)
	defer wipe(prefix)
	kDate := hmacSha256(prefix, []byte(dateStamp))
	kRegion := hmacSha256(kDate, []byte(s.Region))
	wipe(kDate)
	kService := hmacSha256(kRegion, []byte(s.Service))
	wipe(kRegion)
	final := hmacSha256(kService, []byte("aws4_request"))
	wipe(kService)
	return final
}

func canonicalSignedHeaders(r *http.Request) (signed, canonical string) {
	r.Header.Set("Host", r.Host)
	names := make([]string, 0, len(r.Header))
	for k := range r.Header {
		names = append(names, strings.ToLower(k))
	}
	sort.Strings(names)
	var sigHdrs []string
	var canon strings.Builder
	for _, n := range names {
		sigHdrs = append(sigHdrs, n)
		var vs []string
		for _, v := range r.Header.Values(http.CanonicalHeaderKey(n)) {
			vs = append(vs, strings.TrimSpace(v))
		}
		if len(vs) == 0 {
			vs = r.Header.Values(n)
		}
		canon.WriteString(n)
		canon.WriteString(":")
		canon.WriteString(strings.Join(vs, ","))
		canon.WriteString("\n")
	}
	out := canon.String()
	if out != "" {
		out = out[:len(out)-1]
	}
	return strings.Join(sigHdrs, ";"), out
}

func canonicalQueryString(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		vs := append([]string(nil), q[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			if i > 0 || b.Len() > 0 {
				b.WriteByte('&')
			}
			b.WriteString(url.QueryEscape(k))
			b.WriteByte('=')
			b.WriteString(url.QueryEscape(v))
		}
	}
	return b.String()
}

func canonicalURIPath(p string) string {
	if p == "" {
		return "/"
	}
	return p
}

func hashHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSha256(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}

type CustomStrategy struct {
	CustomName string
	Signer     func(ctx context.Context, r *http.Request) error
}

func (s *CustomStrategy) Apply(ctx context.Context, r *http.Request) error {
	if s.Signer == nil {
		return errors.New("http_auth_custom_signer_missing")
	}
	return s.Signer(ctx, r)
}

func wipe(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
