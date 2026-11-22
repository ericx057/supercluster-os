package base

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func req(t *testing.T, method, url string, body io.Reader) *http.Request {
	t.Helper()
	r, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestBearer_Apply_SetsAuthorizationHeader(t *testing.T) {
	s := &BearerStrategy{Token: NewSecret("tk")}
	r := req(t, "GET", "https://a/", nil)
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if r.Header.Get("Authorization") != "Bearer tk" {
		t.Fatalf("auth=%q", r.Header.Get("Authorization"))
	}
}

func TestBearer_Apply_EmptyToken(t *testing.T) {
	s := &BearerStrategy{}
	err := s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if err == nil {
		t.Fatal("empty token must error")
	}
}

func TestBasic_Apply_SetsAuthorizationHeader(t *testing.T) {
	s := &BasicStrategy{Username: "u", Password: NewSecret("p")}
	r := req(t, "GET", "https://a/", nil)
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	expect := "Basic " + base64.StdEncoding.EncodeToString([]byte("u:p"))
	if r.Header.Get("Authorization") != expect {
		t.Fatalf("got %q want %q", r.Header.Get("Authorization"), expect)
	}
}

func TestBasic_Apply_EmptyUser(t *testing.T) {
	s := &BasicStrategy{Password: NewSecret("p")}
	err := s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if err == nil {
		t.Fatal("empty user must error")
	}
}

func TestAPIKeyHeader_Apply_SetsCustomHeader(t *testing.T) {
	s := &APIKeyHeaderStrategy{HeaderName: "X-API-Key", Token: NewSecret("abc")}
	r := req(t, "GET", "https://a/", nil)
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if r.Header.Get("X-API-Key") != "abc" {
		t.Fatalf("header=%q", r.Header.Get("X-API-Key"))
	}
}

func TestAPIKeyHeader_Apply_NameRequired(t *testing.T) {
	s := &APIKeyHeaderStrategy{Token: NewSecret("x")}
	if err := s.Apply(context.Background(), req(t, "GET", "https://a/", nil)); err == nil {
		t.Fatal("header name required")
	}
}

func TestAPIKeyQuery_Apply_AppendsQueryParam(t *testing.T) {
	s := &APIKeyQueryStrategy{ParamName: "apikey", Token: NewSecret("abc")}
	r := req(t, "GET", "https://a/?x=1", nil)
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if r.URL.Query().Get("apikey") != "abc" {
		t.Fatalf("url=%q", r.URL.String())
	}
	if r.URL.Query().Get("x") != "1" {
		t.Fatal("existing query param lost")
	}
}

type fakeDriverForOAuth struct {
	mu        sync.Mutex
	calls     atomic.Int32
	body      string
	status    int
	respDelay time.Duration
}

func (f *fakeDriverForOAuth) Do(ctx context.Context, r *http.Request) (*http.Response, error) {
	f.calls.Add(1)
	if f.respDelay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(f.respDelay):
		}
	}
	st := f.status
	if st == 0 {
		st = 200
	}
	return &http.Response{
		StatusCode: st,
		Body:       io.NopCloser(bytes.NewReader([]byte(f.body))),
		Header:     http.Header{},
	}, nil
}

func newOAuth(t *testing.T, driver oAuthDriver, allow AllowList) *OAuthClientCredentialsStrategy {
	t.Helper()
	clk := time.Now
	return &OAuthClientCredentialsStrategy{
		TokenURL:     "https://api.example.test/oauth/token",
		ClientID:     "c",
		ClientSecret: NewSecret("s"),
		Driver:       driver,
		AllowList:    allow,
		Clock:        clk,
	}
}

func TestOAuth_FetchesAndCachesToken(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"access_token": "T1", "expires_in": 3600})
	fd := &fakeDriverForOAuth{body: string(body), status: 200}
	allow, _ := NewAllowList([]string{"api.example.test"})
	s := newOAuth(t, fd, allow)

	for i := 0; i < 3; i++ {
		r := req(t, "GET", "https://a/", nil)
		if err := s.Apply(context.Background(), r); err != nil {
			t.Fatal(err)
		}
		if r.Header.Get("Authorization") != "Bearer T1" {
			t.Fatalf("auth=%q", r.Header.Get("Authorization"))
		}
	}
	if fd.calls.Load() != 1 {
		t.Fatalf("expected 1 fetch, got %d", fd.calls.Load())
	}
}

func TestOAuth_RefetchesAfterExpiry(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"access_token": "T1", "expires_in": 60})
	fd := &fakeDriverForOAuth{body: string(body), status: 200}
	allow, _ := NewAllowList([]string{"api.example.test"})
	now := time.Now()
	s := newOAuth(t, fd, allow)
	s.Clock = func() time.Time { return now }
	_ = s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if fd.calls.Load() != 1 {
		t.Fatalf("calls=%d", fd.calls.Load())
	}
	now = now.Add(2 * time.Minute)
	_ = s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if fd.calls.Load() != 2 {
		t.Fatalf("calls=%d", fd.calls.Load())
	}
}

func TestOAuth_TokenURLNotInAllowlist(t *testing.T) {
	fd := &fakeDriverForOAuth{body: `{"access_token":"x"}`, status: 200}
	allow, _ := NewAllowList([]string{"other.test"})
	s := newOAuth(t, fd, allow)
	err := s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if err == nil || !strings.Contains(err.Error(), "http_auth_oauth_token_url_not_allowed") {
		t.Fatalf("err=%v", err)
	}
}

func TestOAuth_Non200_Error(t *testing.T) {
	fd := &fakeDriverForOAuth{body: `{"error":"x"}`, status: 401}
	allow, _ := NewAllowList([]string{"api.example.test"})
	s := newOAuth(t, fd, allow)
	err := s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if err == nil || !strings.Contains(err.Error(), "http_auth_oauth_token_fetch_failed") {
		t.Fatalf("err=%v", err)
	}
}

func TestOAuth_NoExpiresIn_DefaultsTo3600(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"access_token": "T1"})
	fd := &fakeDriverForOAuth{body: string(body), status: 200}
	allow, _ := NewAllowList([]string{"api.example.test"})
	now := time.Now()
	s := newOAuth(t, fd, allow)
	s.Clock = func() time.Time { return now }
	_ = s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	now = now.Add(3500 * time.Second)
	_ = s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if fd.calls.Load() != 1 {
		t.Fatalf("expected cache hit (calls=1), got %d", fd.calls.Load())
	}
}

func TestOAuth_OversizeBodyRejected(t *testing.T) {
	huge := make([]byte, 64*1024+128)
	for i := range huge {
		huge[i] = 'A'
	}
	fd := &fakeDriverForOAuth{body: string(huge), status: 200}
	allow, _ := NewAllowList([]string{"api.example.test"})
	s := newOAuth(t, fd, allow)
	r := req(t, "GET", "https://a/", nil)
	err := s.Apply(context.Background(), r)
	if err == nil {
		t.Fatal("expected error for oversize token response, got nil")
	}
	if !strings.Contains(err.Error(), "too_large") {
		t.Errorf("err = %v, want body_too_large", err)
	}
}

func TestOAuth_ConcurrentRefresh_Singleflight(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"access_token": "T1", "expires_in": 3600})
	fd := &fakeDriverForOAuth{body: string(body), status: 200, respDelay: 30 * time.Millisecond}
	allow, _ := NewAllowList([]string{"api.example.test"})
	s := newOAuth(t, fd, allow)
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
		}()
	}
	wg.Wait()
	if fd.calls.Load() != 1 {
		t.Fatalf("expected singleflight (1 call), got %d", fd.calls.Load())
	}
}

func TestSigV4_Apply_SignsRequest(t *testing.T) {
	clk := func() time.Time { return time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC) }
	s := &SigV4Strategy{
		AccessKey: "AKIDEXAMPLE",
		SecretKey: NewSecret("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
		Region:    "us-east-1",
		Service:   "iam",
		Clock:     clk,
	}
	r := req(t, "GET", "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08", nil)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 ") {
		t.Fatalf("auth=%q", auth)
	}
	if !strings.Contains(auth, "Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request") {
		t.Fatalf("missing credential scope: %q", auth)
	}
	if r.Header.Get("X-Amz-Date") != "20150830T123600Z" {
		t.Fatalf("date=%q", r.Header.Get("X-Amz-Date"))
	}
	r2 := req(t, "GET", "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08", nil)
	r2.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	_ = s.Apply(context.Background(), r2)
	if r2.Header.Get("Authorization") != auth {
		t.Fatal("signature non-deterministic")
	}
}

func TestSigV4_Apply_BodyHashed(t *testing.T) {
	clk := func() time.Time { return time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC) }
	s := &SigV4Strategy{AccessKey: "k", SecretKey: NewSecret("sec"), Region: "us-east-1", Service: "exec", Clock: clk}
	r := req(t, "POST", "https://a.example.test/v1/x", bytes.NewReader([]byte("hello")))
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	got := r.Header.Get("X-Amz-Content-Sha256")
	if got == "" || got == emptyHash {
		t.Fatalf("body hash=%q", got)
	}
}

func TestCustom_Apply_DelegatesToSigner(t *testing.T) {
	called := false
	s := &CustomStrategy{
		CustomName: "x",
		Signer: func(ctx context.Context, r *http.Request) error {
			called = true
			r.Header.Set("X-Custom", "ok")
			return nil
		},
	}
	r := req(t, "GET", "https://a/", nil)
	if err := s.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if !called || r.Header.Get("X-Custom") != "ok" {
		t.Fatalf("custom not applied")
	}
}

func TestCustom_Apply_MissingSigner(t *testing.T) {
	s := &CustomStrategy{CustomName: "x"}
	err := s.Apply(context.Background(), req(t, "GET", "https://a/", nil))
	if err == nil {
		t.Fatal("missing signer must error")
	}
}

func TestAuthRegistry_RegisterAndGet(t *testing.T) {
	reg := NewAuthRegistry()
	reg.Register("default", &BearerStrategy{Token: NewSecret("tk")})
	got, ok := reg.Get("default")
	if !ok || got == nil {
		t.Fatal("registered strategy not found")
	}
	_, ok = reg.Get("unknown")
	if ok {
		t.Fatal("unknown strategy claimed present")
	}
}

func TestAuthRegistry_RegisterReplaces(t *testing.T) {
	reg := NewAuthRegistry()
	reg.Register("k", &BearerStrategy{Token: NewSecret("a")})
	reg.Register("k", &BearerStrategy{Token: NewSecret("b")})
	got, _ := reg.Get("k")
	bs := got.(*BearerStrategy)
	if string(bs.Token.Bytes()) != "b" {
		t.Fatal("re-register did not replace")
	}
}
