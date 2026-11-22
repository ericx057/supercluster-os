package gateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeVerifier struct {
	subject string
	tenant  string
	ok      bool
}

func (f *fakeVerifier) Verify(_ context.Context, _ string) (Principal, error) {
	if !f.ok {
		return Principal{}, core.New(core.PERMISSION_DENIED, "auth failed")
	}
	return Principal{Subject: f.subject, Tenant: f.tenant}, nil
}

func makeCert(t *testing.T, dnsNames []string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		DNSNames:     dnsNames,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	return cert
}

func makeCertWithURIs(t *testing.T, rawURIs []string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	uris := make([]*url.URL, 0, len(rawURIs))
	for _, raw := range rawURIs {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse URI %q: %v", raw, err)
		}
		uris = append(uris, u)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test-uri"},
		URIs:         uris,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	return cert
}

func assertPermissionDenied(t *testing.T, err error) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED, got %s", ce.Code)
	}
}

func TestNewAuthenticator_NilVerifier(t *testing.T) {
	_, err := NewAuthenticator(nil, []string{"agent.internal"}, nil)
	assertPermissionDenied(t, err)
}

func TestNewAuthenticator_EmptyAllowedSANs(t *testing.T) {
	v := &fakeVerifier{subject: "s", ok: true}
	_, err := NewAuthenticator(v, nil, nil)
	assertPermissionDenied(t, err)

	_, err = NewAuthenticator(v, []string{}, nil)
	assertPermissionDenied(t, err)
}

func TestCheck_NoCerts(t *testing.T) {
	v := &fakeVerifier{subject: "s", ok: true}
	a, err := NewAuthenticator(v, []string{"agent.internal"}, nil)
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	_, err = a.Check(context.Background(), nil, "bearer-token")
	assertPermissionDenied(t, err)
}

func TestCheck_EmptyCertSlice(t *testing.T) {
	v := &fakeVerifier{subject: "s", ok: true}
	a, _ := NewAuthenticator(v, []string{"agent.internal"}, nil)
	_, err := a.Check(context.Background(), []*x509.Certificate{}, "bearer-token")
	assertPermissionDenied(t, err)
}

func TestCheck_SANNotInAllowList(t *testing.T) {
	v := &fakeVerifier{subject: "s", ok: true}
	a, _ := NewAuthenticator(v, []string{"agent.internal"}, nil)
	cert := makeCert(t, []string{"other.host"})
	_, err := a.Check(context.Background(), []*x509.Certificate{cert}, "bearer-token")
	assertPermissionDenied(t, err)
}

func TestCheck_EmptyBearer(t *testing.T) {
	v := &fakeVerifier{subject: "s", ok: true}
	a, _ := NewAuthenticator(v, []string{"agent.internal"}, nil)
	cert := makeCert(t, []string{"agent.internal"})
	_, err := a.Check(context.Background(), []*x509.Certificate{cert}, "")
	assertPermissionDenied(t, err)
}

func TestCheck_VerifierError_AlgNoneSimulation(t *testing.T) {
	v := &fakeVerifier{subject: "", ok: false}
	a, _ := NewAuthenticator(v, []string{"agent.internal"}, nil)
	cert := makeCert(t, []string{"agent.internal"})
	_, err := a.Check(context.Background(), []*x509.Certificate{cert}, "alg-none-token")
	assertPermissionDenied(t, err)
}

func TestCheck_ValidCertAndBearer(t *testing.T) {
	v := &fakeVerifier{subject: "agent-007", ok: true}
	a, _ := NewAuthenticator(v, []string{"agent.internal", "agent2.internal"}, nil)
	cert := makeCert(t, []string{"agent.internal"})
	p, err := a.Check(context.Background(), []*x509.Certificate{cert}, "good-token")
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if p.Subject != "agent-007" {
		t.Errorf("Subject: got %q, want %q", p.Subject, "agent-007")
	}
	if p.SAN != "agent.internal" {
		t.Errorf("SAN: got %q, want %q", p.SAN, "agent.internal")
	}
}

func TestCheck_PreservesTenantFromVerifier(t *testing.T) {
	v := &fakeVerifier{subject: "s", tenant: "acme", ok: true}
	a, err := NewAuthenticator(v, []string{"svc.example"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cert := makeCert(t, []string{"svc.example"})
	got, err := a.Check(context.Background(), []*x509.Certificate{cert}, "Bearer x")
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if got.Tenant != "acme" {
		t.Fatalf("tenant dropped by Check: %q", got.Tenant)
	}
}

func TestCheck_SANBoundToCert(t *testing.T) {
	v := &fakeVerifier{subject: "bot", ok: true}
	a, _ := NewAuthenticator(v, []string{"agent.internal", "agent2.internal"}, nil)
	cert := makeCert(t, []string{"agent2.internal"})
	p, err := a.Check(context.Background(), []*x509.Certificate{cert}, "tok")
	if err != nil {
		t.Fatalf("expected success: %v", err)
	}
	if p.SAN != "agent2.internal" {
		t.Errorf("SAN bound to wrong value: got %q, want %q", p.SAN, "agent2.internal")
	}
}

func TestCheck_MultipleDNSNames_FirstMatchWins(t *testing.T) {
	v := &fakeVerifier{subject: "multi", ok: true}
	a, _ := NewAuthenticator(v, []string{"agent.internal"}, nil)
	cert := makeCert(t, []string{"unknown.host", "agent.internal"})
	p, err := a.Check(context.Background(), []*x509.Certificate{cert}, "tok")
	if err != nil {
		t.Fatalf("expected success: %v", err)
	}
	if p.SAN != "agent.internal" {
		t.Errorf("SAN: got %q, want %q", p.SAN, "agent.internal")
	}
}

func TestCheck_URISAN_Success(t *testing.T) {
	const spiffeURI = "spiffe://cluster/agent"
	v := &fakeVerifier{subject: "spiffe-agent", ok: true}
	a, _ := NewAuthenticator(v, []string{spiffeURI}, nil)
	cert := makeCertWithURIs(t, []string{spiffeURI})
	p, err := a.Check(context.Background(), []*x509.Certificate{cert}, "good-token")
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if p.Subject != "spiffe-agent" {
		t.Errorf("Subject: got %q, want %q", p.Subject, "spiffe-agent")
	}
	if p.SAN != spiffeURI {
		t.Errorf("SAN: got %q, want %q", p.SAN, spiffeURI)
	}
}

func TestCheck_URISAN_Denial(t *testing.T) {
	v := &fakeVerifier{subject: "s", ok: true}
	a, _ := NewAuthenticator(v, []string{"spiffe://cluster/allowed"}, nil)
	cert := makeCertWithURIs(t, []string{"spiffe://cluster/other"})
	_, err := a.Check(context.Background(), []*x509.Certificate{cert}, "good-token")
	assertPermissionDenied(t, err)
}

func TestCheck_VerifierError_WrappedCoreError(t *testing.T) {
	inner := core.New(core.PERMISSION_DENIED, "token expired")
	wrapped := &wrappingVerifier{err: fmt.Errorf("oidc: %w", inner)}
	a, _ := NewAuthenticator(wrapped, []string{"agent.internal"}, nil)
	cert := makeCert(t, []string{"agent.internal"})
	_, err := a.Check(context.Background(), []*x509.Certificate{cert}, "expired-token")
	assertPermissionDenied(t, err)
}

type wrappingVerifier struct{ err error }

func (w *wrappingVerifier) Verify(_ context.Context, _ string) (Principal, error) {
	return Principal{}, w.err
}

func TestAsCoreError_NilIsNotACoreError(t *testing.T) {
	var ce *core.Error
	if asCoreError(nil, &ce) {
		t.Error("asCoreError(nil) must return false")
	}
}

func TestCheck_VerifierReturnsPlainError(t *testing.T) {
	plainErr := errors.New("some plain error from verifier")
	plainVerifier := &wrappingVerifier{err: plainErr}
	a, _ := NewAuthenticator(plainVerifier, []string{"agent.internal"}, nil)
	cert := makeCert(t, []string{"agent.internal"})
	_, err := a.Check(context.Background(), []*x509.Certificate{cert}, "token")
	assertPermissionDenied(t, err)
}
