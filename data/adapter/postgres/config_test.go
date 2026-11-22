package postgres

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"math/big"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestParseTLSMode_validStrings(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want TLSMode
	}{
		{"disable", TLSModeDisable},
		{"prefer", TLSModePrefer},
		{"require", TLSModeRequire},
		{"verify-ca", TLSModeVerifyCA},
		{"verify-full", TLSModeVerifyFull},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.in, func(t *testing.T) {
			t.Parallel()
			got, err := ParseTLSMode(tc.in)
			if err != nil {
				t.Fatalf("ParseTLSMode(%q): unexpected error: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("ParseTLSMode(%q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestParseTLSMode_unknown(t *testing.T) {
	t.Parallel()
	_, err := ParseTLSMode("bogus")
	if err == nil {
		t.Fatal("expected error for unknown TLS mode, got nil")
	}
}

func TestTLSMode_String(t *testing.T) {
	t.Parallel()
	cases := []struct {
		mode TLSMode
		want string
	}{
		{TLSModeUnspecified, "unspecified"},
		{TLSModeDisable, "disable"},
		{TLSModePrefer, "prefer"},
		{TLSModeRequire, "require"},
		{TLSModeVerifyCA, "verify-ca"},
		{TLSModeVerifyFull, "verify-full"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.mode.String(); got != tc.want {
				t.Fatalf("TLSMode(%d).String() = %q, want %q", tc.mode, got, tc.want)
			}
		})
	}
}

func TestParsePgConfig_DSN_basic(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn": "postgres://alice@db.example.com:5433/mydb?sslmode=require",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.Host != "db.example.com" {
		t.Errorf("Host: want %q, got %q", "db.example.com", got.Host)
	}
	if got.Port != 5433 {
		t.Errorf("Port: want 5433, got %d", got.Port)
	}
	if got.User != "alice" {
		t.Errorf("User: want %q, got %q", "alice", got.User)
	}
	if got.Database != "mydb" {
		t.Errorf("Database: want %q, got %q", "mydb", got.Database)
	}
	if got.TLSMode != TLSModeRequire {
		t.Errorf("TLSMode: want %v, got %v", TLSModeRequire, got.TLSMode)
	}
}

func TestParsePgConfig_EndpointFallback(t *testing.T) {
	t.Parallel()
	got, err := ParsePgConfig(core.ConnectionConfig{Endpoint: "db:5433", Options: map[string]string{"database": "d"}})
	if err != nil || got.Host != "db" || got.Port != 5433 {
		t.Fatalf("endpoint fallback: got %+v, %v", got, err)
	}
	for _, c := range []core.ConnectionConfig{
		{Endpoint: "db", Options: map[string]string{"database": "d"}},
		{Endpoint: "db:0", Options: map[string]string{"database": "d"}},
		{Endpoint: "db:5433", Options: map[string]string{"database": "d", "port": "5432"}},
	} {
		if _, err := ParsePgConfig(c); err == nil {
			t.Errorf("endpoint %q with options %v must be refused", c.Endpoint, c.Options)
		}
	}
}

func TestParsePgConfig_DSN_defaultPort(t *testing.T) {
	t.Parallel()

	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn": "postgres://user@host/db",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.Port != 5432 {
		t.Errorf("Port: want 5432, got %d", got.Port)
	}
}

func TestParsePgConfig_individualFields(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "5432",
			"user":     "bob",
			"database": "testdb",
			"sslmode":  "verify-full",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.Host != "pg.internal" {
		t.Errorf("Host: want pg.internal, got %q", got.Host)
	}
	if got.Port != 5432 {
		t.Errorf("Port: want 5432, got %d", got.Port)
	}
	if got.User != "bob" {
		t.Errorf("User: want bob, got %q", got.User)
	}
	if got.Database != "testdb" {
		t.Errorf("Database: want testdb, got %q", got.Database)
	}
	if got.TLSMode != TLSModeVerifyFull {
		t.Errorf("TLSMode: want %v, got %v", TLSModeVerifyFull, got.TLSMode)
	}
}

func TestParsePgConfig_dsnFieldConflict(t *testing.T) {
	t.Parallel()

	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn":  "postgres://user@host-a/db",
			"host": "host-b",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY error for host conflict, got nil")
	}
	var ce *core.Error
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
		_ = ce
	}
}

func TestParsePgConfig_dsnPortConflict(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn":  "postgres://user@host:5433/db",
			"port": "5432",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY error for port conflict, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_dsnDatabaseConflict(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn":      "postgres://user@host/db1",
			"database": "db2",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY error for database conflict, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_pinnedCertValidHex(t *testing.T) {
	t.Parallel()
	pin := "a3b4c5d6e7f8a3b4c5d6e7f8a3b4c5d6e7f8a3b4c5d6e7f8a3b4c5d6e7f8a3b4"
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "pg.internal",
			"port":                      "5432",
			"database":                  "db",
			"pinned_server_cert_sha256": pin,
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.PinnedServerCertSHA256 != pin {
		t.Errorf("PinnedServerCertSHA256: want %q, got %q", pin, got.PinnedServerCertSHA256)
	}
}

func TestParsePgConfig_pinnedCertTooShort(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "pg.internal",
			"port":                      "5432",
			"database":                  "db",
			"pinned_server_cert_sha256": "abc123",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected error for malformed pin hex, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_pinnedCertInvalidChars(t *testing.T) {
	t.Parallel()

	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "pg.internal",
			"port":                      "5432",
			"database":                  "db",
			"pinned_server_cert_sha256": "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected error for non-hex chars in pin, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_poolDefaults(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "5432",
			"database": "db",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.PoolSize != 10 {
		t.Errorf("PoolSize: want 10 (default), got %d", got.PoolSize)
	}
	if got.MaxLifetime != time.Hour {
		t.Errorf("MaxLifetime: want 1h (default), got %v", got.MaxLifetime)
	}
	if got.IdleTimeout != 10*time.Minute {
		t.Errorf("IdleTimeout: want 10m (default), got %v", got.IdleTimeout)
	}
}

func TestParsePgConfig_poolExplicit(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":         "pg.internal",
			"port":         "5432",
			"database":     "db",
			"pool_size":    "25",
			"max_lifetime": "2h",
			"idle_timeout": "5m",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.PoolSize != 25 {
		t.Errorf("PoolSize: want 25, got %d", got.PoolSize)
	}
	if got.MaxLifetime != 2*time.Hour {
		t.Errorf("MaxLifetime: want 2h, got %v", got.MaxLifetime)
	}
	if got.IdleTimeout != 5*time.Minute {
		t.Errorf("IdleTimeout: want 5m, got %v", got.IdleTimeout)
	}
}

func TestParsePgConfig_statementTimeoutDefault(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "5432",
			"database": "db",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.StatementTimeout != 30*time.Second {
		t.Errorf("StatementTimeout: want 30s (default), got %v", got.StatementTimeout)
	}
}

func TestParsePgConfig_maxInFlightDefault(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "5432",
			"database": "db",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.MaxInFlight != 1000 {
		t.Errorf("MaxInFlight: want 1000 (default), got %d", got.MaxInFlight)
	}
}

func TestParsePgConfig_statementTimeoutExplicit(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":              "pg.internal",
			"port":              "5432",
			"database":          "db",
			"statement_timeout": "60s",
			"max_in_flight":     "500",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.StatementTimeout != 60*time.Second {
		t.Errorf("StatementTimeout: want 60s, got %v", got.StatementTimeout)
	}
	if got.MaxInFlight != 500 {
		t.Errorf("MaxInFlight: want 500, got %d", got.MaxInFlight)
	}
}

func TestParsePgConfig_readOnly(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want bool
	}{
		{"true", true},
		{"false", false},
		{"1", true},
		{"0", false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.in, func(t *testing.T) {
			t.Parallel()
			cfg := core.ConnectionConfig{
				Options: map[string]string{
					"host":      "pg.internal",
					"port":      "5432",
					"database":  "db",
					"read_only": tc.in,
				},
			}
			got, err := ParsePgConfig(cfg)
			if err != nil {
				t.Fatalf("ParsePgConfig: unexpected error: %v", err)
			}
			if got.ReadOnly != tc.want {
				t.Errorf("ReadOnly: want %v, got %v", tc.want, got.ReadOnly)
			}
		})
	}
}

func TestParsePgConfig_readOnlyDefault(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "5432",
			"database": "db",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.ReadOnly {
		t.Error("ReadOnly: want false (default), got true")
	}
}

func TestParsePgConfig_readOnlyInvalid(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":      "pg.internal",
			"port":      "5432",
			"database":  "db",
			"read_only": "yes",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for invalid read_only value, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_secretRefFromCfg(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		SecretRef: "vault://mypath",
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "5432",
			"database": "db",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.SecretRef != "vault://mypath" {
		t.Errorf("SecretRef: want %q, got %q", "vault://mypath", got.SecretRef)
	}
}

func TestParsePgConfig_secretRefFromOptions(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":       "pg.internal",
			"port":       "5432",
			"database":   "db",
			"secret_ref": "vault://optpath",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.SecretRef != "vault://optpath" {
		t.Errorf("SecretRef: want %q, got %q", "vault://optpath", got.SecretRef)
	}
}

func TestParsePgConfig_secretRefCfgTakesPrecedence(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		SecretRef: "vault://primary",
		Options: map[string]string{
			"host":       "pg.internal",
			"port":       "5432",
			"database":   "db",
			"secret_ref": "vault://secondary",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}

	if got.SecretRef != "vault://primary" {
		t.Errorf("SecretRef: want %q (cfg takes precedence), got %q", "vault://primary", got.SecretRef)
	}
}

func TestParsePgConfig_emptyHost(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"port":     "5432",
			"database": "db",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for empty host, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_emptyDatabase(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host": "pg.internal",
			"port": "5432",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for empty database, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func TestParsePgConfig_portZero(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"host":     "pg.internal",
			"port":     "0",
			"database": "db",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for port=0, got nil")
	}
	if !isErrorCode(err, core.INVALID_QUERY) {
		t.Errorf("expected INVALID_QUERY, got: %v", err)
	}
}

func selfSignedDERCert(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("x509.CreateCertificate: %v", err)
	}
	return der
}

func TestVerifyPinnedCert_match(t *testing.T) {
	t.Parallel()
	der := selfSignedDERCert(t)
	sum := sha256.Sum256(der)
	pin := hex.EncodeToString(sum[:])

	if err := VerifyPinnedCert(der, pin); err != nil {
		t.Fatalf("VerifyPinnedCert: unexpected error for matching pin: %v", err)
	}
}

func TestVerifyPinnedCert_matchCaseInsensitive(t *testing.T) {
	t.Parallel()
	der := selfSignedDERCert(t)
	sum := sha256.Sum256(der)
	pin := hex.EncodeToString(sum[:])

	upper := ""
	for _, ch := range pin {
		if ch >= 'a' && ch <= 'f' {
			upper += string(rune(ch - 32))
		} else {
			upper += string(ch)
		}
	}
	if err := VerifyPinnedCert(der, upper); err != nil {
		t.Fatalf("VerifyPinnedCert: upper-case pin should be accepted: %v", err)
	}
}

func TestVerifyPinnedCert_mismatch(t *testing.T) {
	t.Parallel()
	der := selfSignedDERCert(t)

	wrongDer := selfSignedDERCert(t)
	sum := sha256.Sum256(wrongDer)
	pin := hex.EncodeToString(sum[:])

	err := VerifyPinnedCert(der, pin)
	if err == nil {
		t.Fatal("expected PERMISSION_DENIED for pin mismatch, got nil")
	}
	if !isErrorCode(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED, got: %v", err)
	}
}

func TestVerifyPinnedCert_emptyPinDisabled(t *testing.T) {
	t.Parallel()
	der := selfSignedDERCert(t)

	if err := VerifyPinnedCert(der, ""); err != nil {
		t.Fatalf("VerifyPinnedCert: empty pin should be a no-op: %v", err)
	}
}

func isErrorCode(err error, code core.ErrorCode) bool {
	ce, ok := err.(*core.Error)
	return ok && ce.Code == code
}
