package boot

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServerTLSMissingCertMaterialFails(t *testing.T) {
	if _, err := ServerTLS("/no/such/cert.pem", "/no/such/key.pem", "/no/such/ca.pem"); err == nil {
		t.Fatal("ServerTLS with missing cert material must error")
	}
}

func TestEtcdClientSecureRequiresCABundle(t *testing.T) {
	if _, err := EtcdClient([]string{"127.0.0.1:2379"}, "", "", "", false); err == nil {
		t.Fatal("EtcdClient(secure) without a CA bundle must error")
	}
	if _, err := EtcdClient([]string{"127.0.0.1:2379"}, "", "", "/no/such/ca", false); err == nil {
		t.Fatal("EtcdClient(secure) with an unreadable CA bundle must error")
	}
}

func TestEtcdClientSecureBuildsWithCAOnly(t *testing.T) {
	caPath, _ := writeSelfSignedPair(t, t.TempDir())
	c, err := EtcdClient([]string{"127.0.0.1:2379"}, "", "", caPath, false)
	if err != nil {
		t.Fatalf("EtcdClient(CA-only): %v", err)
	}
	_ = c.Close()
}

func TestEtcdClientMutualTLSIsBothOrNeither(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeSelfSignedPair(t, dir)
	for _, tc := range []struct{ name, cert, key string }{
		{"cert without key", certPath, ""},
		{"key without cert", "", keyPath},
		{"unloadable pair", "/no/such/cert", "/no/such/key"},
	} {
		if _, err := EtcdClient([]string{"127.0.0.1:2379"}, tc.cert, tc.key, certPath, false); err == nil {
			t.Fatalf("EtcdClient(%s) must error", tc.name)
		}
	}
	c, err := EtcdClient([]string{"127.0.0.1:2379"}, certPath, keyPath, certPath, false)
	if err != nil {
		t.Fatalf("EtcdClient(mTLS): %v", err)
	}
	_ = c.Close()
}

func TestEtcdClientInsecureBuilds(t *testing.T) {
	c, err := EtcdClient([]string{"127.0.0.1:2379"}, "", "", "", true)
	if err != nil {
		t.Fatalf("EtcdClient(insecure): %v", err)
	}
	if c == nil {
		t.Fatal("EtcdClient(insecure) returned nil client")
	}
	_ = c.Close()
}

func TestClientTLSCarriesTheClientCertificate(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeSelfSignedPair(t, dir)
	cfg, err := ClientTLS(certPath, keyPath, certPath)
	if err != nil {
		t.Fatalf("ClientTLS: %v", err)
	}
	if len(cfg.Certificates) != 1 {
		t.Fatalf("ClientTLS produced %d client certificates, want 1 (a client without one is rejected by RequireAndVerifyClientCert)", len(cfg.Certificates))
	}
	if cfg.RootCAs == nil {
		t.Fatal("ClientTLS must pin the server trust root, never fall back to system roots")
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("ClientTLS MinVersion = %d, want TLS 1.3 (matching ServerTLS)", cfg.MinVersion)
	}
}

func TestClientTLSFailsClosed(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeSelfSignedPair(t, dir)
	if _, err := ClientTLS("/no/such/cert", "/no/such/key", certPath); err == nil {
		t.Fatal("ClientTLS with missing cert material must error")
	}
	if _, err := ClientTLS(certPath, keyPath, "/no/such/ca"); err == nil {
		t.Fatal("ClientTLS with an unreadable CA bundle must error")
	}
	empty := filepath.Join(dir, "empty.pem")
	if err := os.WriteFile(empty, []byte("not a cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ClientTLS(certPath, keyPath, empty); err == nil {
		t.Fatal("ClientTLS with a CA bundle holding no certificates must error")
	}
}

func writeSelfSignedPair(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "boot-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
		KeyUsage:     x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath = filepath.Join(dir, "tls.crt")
	keyPath = filepath.Join(dir, "tls.key")
	for _, b := range []struct {
		path, typ string
		der       []byte
	}{{certPath, "CERTIFICATE", der}, {keyPath, "PRIVATE KEY", keyDER}} {
		if err := os.WriteFile(b.path, pem.EncodeToMemory(&pem.Block{Type: b.typ, Bytes: b.der}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certPath, keyPath
}

func TestServerTLSNoClientCert(t *testing.T) {
	cert, key := writeSelfSignedPair(t, t.TempDir())
	cfg, err := ServerTLSNoClientCert(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ClientAuth != tls.NoClientCert || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("cfg = %+v", cfg)
	}
	if len(cfg.CipherSuites) == 0 {
		t.Fatal("cipher suites must be pinned")
	}
	for _, id := range cfg.CipherSuites {
		name := tls.CipherSuiteName(id)
		if strings.Contains(name, "_CBC_") || !(strings.Contains(name, "_GCM_") || strings.Contains(name, "CHACHA20")) {
			t.Fatalf("non-AEAD suite offered: %s", name)
		}
	}
	if _, err := ServerTLSNoClientCert(cert, "/nope"); err == nil {
		t.Fatal("an unloadable key must be fatal")
	}
}
