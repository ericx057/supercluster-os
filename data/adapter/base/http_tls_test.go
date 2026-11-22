package base

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"
)

var (
	_ = pkix.Name{}
	_ = x509.Certificate{}
)

func TestTLSPolicy_BuildConfig_DefaultMin1_3(t *testing.T) {
	p, err := NewTLSPolicy(TLSPolicyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := p.BuildConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion=%x", cfg.MinVersion)
	}
}

func TestTLSPolicy_BuildConfig_OptInMin1_2(t *testing.T) {
	p, err := NewTLSPolicy(TLSPolicyOptions{MinVersionWire: 0x0303})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := p.BuildConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion=%x", cfg.MinVersion)
	}
}

func TestTLSPolicy_BuildConfig_RejectsBelow1_2(t *testing.T) {
	_, err := NewTLSPolicy(TLSPolicyOptions{MinVersionWire: 0x0302})
	if err == nil {
		t.Fatal("expected rejection")
	}
}

func TestTLSPolicy_VerifyPin_MatchesGoldenFingerprint(t *testing.T) {
	leaf := []byte("dummy-der-cert-bytes-for-test")
	sum := sha256.Sum256(leaf)
	pin := hex.EncodeToString(sum[:])
	p, err := NewTLSPolicy(TLSPolicyOptions{PinSHA256: pin})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.VerifyPeerCertificate([][]byte{leaf}, nil); err != nil {
		t.Fatalf("verify=%v", err)
	}
}

func TestTLSPolicy_VerifyPin_MismatchRejected(t *testing.T) {
	pin := strings.Repeat("a", 64)
	p, err := NewTLSPolicy(TLSPolicyOptions{PinSHA256: pin})
	if err != nil {
		t.Fatal(err)
	}
	leaf := []byte("real-cert-bytes")
	err = p.VerifyPeerCertificate([][]byte{leaf}, nil)
	if err == nil || !strings.Contains(err.Error(), "http_tls_pin_mismatch") {
		t.Fatalf("err=%v", err)
	}
}

func TestTLSPolicy_BuildConfig_PinChecksEveryConnection(t *testing.T) {
	leaf := []byte("pinned-leaf")
	sum := sha256.Sum256(leaf)
	p, err := NewTLSPolicy(TLSPolicyOptions{PinSHA256: hex.EncodeToString(sum[:])})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := p.BuildConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.VerifyPeerCertificate != nil || cfg.VerifyConnection == nil {
		t.Fatal("pin must be enforced in VerifyConnection, not VerifyPeerCertificate")
	}
	state := func(raw []byte) tls.ConnectionState {
		return tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Raw: raw}}}
	}
	if err := cfg.VerifyConnection(state(leaf)); err != nil {
		t.Fatalf("pinned leaf refused: %v", err)
	}
	if err := cfg.VerifyConnection(state([]byte("other-leaf"))); err == nil {
		t.Fatal("unpinned leaf accepted")
	}
	if err := cfg.VerifyConnection(tls.ConnectionState{}); err == nil {
		t.Fatal("connection with no peer certificate accepted")
	}
}

func TestTLSPolicy_VerifyPin_NoPinSkipped(t *testing.T) {
	p, err := NewTLSPolicy(TLSPolicyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.VerifyPeerCertificate([][]byte{[]byte("x")}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestTLSPolicy_BuildConfig_InsecureSkipVerifyNever(t *testing.T) {
	p, err := NewTLSPolicy(TLSPolicyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := p.BuildConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.InsecureSkipVerify {
		t.Fatal("must always verify")
	}
}

func TestTLSPolicy_BuildConfig_MTLSCertLoaded(t *testing.T) {
	certPEM, keyPEM := generateEd25519Keypair(t)
	p, err := NewTLSPolicy(TLSPolicyOptions{
		MTLSCertPEM: certPEM,
		MTLSKeyPEM:  keyPEM,
	})
	if err != nil {
		t.Fatalf("NewTLSPolicy: %v", err)
	}
	cfg, err := p.BuildConfig()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Certificates) != 1 {
		t.Fatalf("expected 1 cert, got %d", len(cfg.Certificates))
	}
}

func TestTLSPolicy_BuildConfig_MTLSCertCorrupt(t *testing.T) {
	_, err := NewTLSPolicy(TLSPolicyOptions{
		MTLSCertPEM: "not a cert",
		MTLSKeyPEM:  "not a key",
	})
	if err == nil {
		t.Fatal("expected mTLS load error")
	}
}

func TestTLSPolicy_NewTLSPolicy_BadPinFormat(t *testing.T) {
	_, err := NewTLSPolicy(TLSPolicyOptions{PinSHA256: "zz"})
	if err == nil {
		t.Fatal("expected pin format error")
	}
}

func generateEd25519Keypair(t *testing.T) (certPEM, keyPEM string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rest-mtls-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	keyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	return certPEM, keyPEM
}
