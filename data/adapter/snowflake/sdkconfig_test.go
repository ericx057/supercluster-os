//go:build snowflake_sdk

package snowflake

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gosnowflake "github.com/snowflakedb/gosnowflake/v2"
)

func baseSDKTestConfig() Config {
	return Config{
		Account: "acct", User: "svc", Warehouse: "WH", Role: "R",
		Database: "DB", Schema: "PUBLIC",
	}
}

func TestSDKConfig_ResolvesCredentialPerAuth(t *testing.T) {
	resolved := map[string]string{"pw-ref": "hunter2", "tok-ref": "bearer-xyz"}
	resolve := func(s string) (string, error) {
		if v, ok := resolved[s]; ok {
			return v, nil
		}
		return "", errors.New("unknown ref")
	}

	pw := baseSDKTestConfig()
	pw.Auth, pw.PasswordSource, pw.ResolveCredential = AuthPassword, "pw-ref", resolve
	sc, err := sdkConfig(pw)
	if err != nil {
		t.Fatal(err)
	}
	if sc.Authenticator != gosnowflake.AuthTypeSnowflake || sc.Password != "hunter2" {
		t.Fatalf("password auth: got authenticator %v password %q", sc.Authenticator, sc.Password)
	}
	if sc.Account != "acct" || sc.Warehouse != "WH" || sc.Role != "R" || sc.Database != "DB" || sc.Schema != "PUBLIC" {
		t.Fatalf("connection fields not carried: %+v", sc)
	}
	if len(sc.Params) != 0 {
		t.Fatalf("no session parameters expected, got %v", sc.Params)
	}

	oa := baseSDKTestConfig()
	oa.Auth, oa.OAuthTokenSource, oa.ResolveCredential = AuthOAuth, "tok-ref", resolve
	if sc, err = sdkConfig(oa); err != nil {
		t.Fatal(err)
	}
	if sc.Authenticator != gosnowflake.AuthTypeOAuth || sc.Token != "bearer-xyz" {
		t.Fatalf("oauth auth: got authenticator %v token %q", sc.Authenticator, sc.Token)
	}

	bad := baseSDKTestConfig()
	bad.Auth, bad.PasswordSource, bad.ResolveCredential = AuthPassword, "missing", resolve
	if _, err := sdkConfig(bad); err == nil {
		t.Fatal("an unresolvable credential must fail the build")
	}
}

func TestSDKConfig_KeyPair(t *testing.T) {
	key := testRSAKey(t)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "sf.p8")
	if err := os.WriteFile(path, pemOf("PRIVATE KEY", der), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := baseSDKTestConfig()
	cfg.Auth, cfg.PrivateKeyPath = AuthKeyPair, path
	sc, err := sdkConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if sc.Authenticator != gosnowflake.AuthTypeJwt || sc.PrivateKey == nil || !sc.PrivateKey.Equal(key) {
		t.Fatalf("key pair: authenticator %v, key set %v", sc.Authenticator, sc.PrivateKey != nil)
	}
}

func TestSDKConfig_DialFuncCarriesConnections(t *testing.T) {
	refused := errors.New("refused by guard")
	cfg := baseSDKTestConfig()
	cfg.Auth, cfg.PasswordSource = AuthPassword, "pw"
	cfg.ResolveCredential = func(string) (string, error) { return "x", nil }
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) { return nil, refused }
	sc, err := sdkConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tr, ok := sc.Transporter.(*http.Transport)
	if !ok {
		t.Fatalf("Transporter = %T, want *http.Transport", sc.Transporter)
	}
	if tr.Proxy != nil {
		t.Fatal("a proxy would make DialFunc vet the proxy instead of the Snowflake host")
	}
	if _, err := tr.DialContext(context.Background(), "tcp", "10.0.0.1:443"); !errors.Is(err, refused) {
		t.Fatalf("transport did not dial through DialFunc: %v", err)
	}

	cfg.DialFunc = nil
	if sc, _ = sdkConfig(cfg); sc.Transporter != nil {
		t.Fatal("no DialFunc must leave the SDK's own transport")
	}
}

func TestResolveCredentialLabel(t *testing.T) {
	t.Setenv("SF_TEST_PW", "from-env")
	path := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(path, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for src, want := range map[string]string{
		"env:SF_TEST_PW":   "from-env",
		"env://SF_TEST_PW": "from-env",
		"file:" + path:     "from-file",
		"file://" + path:   "from-file",
	} {
		got, err := resolveCredentialLabel(src)
		if err != nil || got != want {
			t.Errorf("%s: got %q, %v; want %q", src, got, err, want)
		}
	}
	for _, src := range []string{"env:SF_TEST_UNSET_VAR", "file:/nonexistent/x", "vault:x"} {
		if _, err := resolveCredentialLabel(src); err == nil {
			t.Errorf("%s: want error", src)
		}
	}
	if _, err := resolveCredentialLabel("hunter2"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("raw value: err = %v, want an error that does not echo it", err)
	}
}

func TestResolvingConnector_ReResolvesPerConnection(t *testing.T) {
	calls := 0
	cfg := baseSDKTestConfig()
	cfg.Auth, cfg.OAuthTokenSource = AuthOAuth, "tok"
	cfg.ResolveCredential = func(string) (string, error) {
		calls++
		if calls > 1 {
			return "", errors.New("rotated away")
		}
		return "t1", nil
	}
	drv, err := NewSDKDriver(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	if _, err := (resolvingConnector{cfg: drv.config}).Connect(context.Background()); err == nil || !strings.Contains(err.Error(), "rotated away") {
		t.Fatalf("Connect err = %v, want the fresh resolution's error", err)
	}
	if calls != 2 {
		t.Fatalf("credential resolved %d times, want once at build and once per connection", calls)
	}
}
