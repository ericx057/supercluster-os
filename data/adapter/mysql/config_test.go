package mysql

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMySQL_ParseTLSMode_validStrings(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want TLSMode
	}{
		{"false", TLSModeFalse},
		{"true", TLSModeTrue},
		{"skip-verify", TLSModeSkipVerify},
		{"preferred", TLSModePreferred},
		{"required", TLSModeRequired},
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

func TestMySQL_TLSMode_String_roundtrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   TLSMode
		want string
	}{
		{TLSModeFalse, "false"},
		{TLSModeTrue, "true"},
		{TLSModeSkipVerify, "skip-verify"},
		{TLSModePreferred, "preferred"},
		{TLSModeRequired, "required"},
		{TLSModeVerifyCA, "verify-ca"},
		{TLSModeVerifyFull, "verify-full"},
		{TLSModeUnspecified, "unspecified"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("TLSMode(%d).String() = %q, want %q", int(tc.in), got, tc.want)
			}
		})
	}
}

func TestMySQL_ParseConfig_DSN(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn": "alice:secret@tcp(db.internal:3307)/finance?tls=required",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.Host != "db.internal" {
		t.Errorf("Host = %q, want db.internal", cfg.Host)
	}
	if cfg.Port != 3307 {
		t.Errorf("Port = %d, want 3307", cfg.Port)
	}
	if cfg.User != "alice" {
		t.Errorf("User = %q, want alice", cfg.User)
	}
	if cfg.Database != "finance" {
		t.Errorf("Database = %q, want finance", cfg.Database)
	}
	if cfg.TLSMode != TLSModeRequired {
		t.Errorf("TLSMode = %v, want TLSModeRequired", cfg.TLSMode)
	}
}

func TestMySQL_ParseConfig_DSN_DefaultPort(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn": "alice@tcp(db.internal)/finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.Port != 3306 {
		t.Errorf("Port = %d, want 3306 default", cfg.Port)
	}
}

func TestMySQL_ParseConfig_IndividualFields(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "3306",
			"user":     "alice",
			"database": "finance",
			"tls":      "verify-full",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.Host != "db.internal" || cfg.Port != 3306 || cfg.User != "alice" ||
		cfg.Database != "finance" || cfg.TLSMode != TLSModeVerifyFull {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestMySQL_ParseConfig_DSNPlusIndividualNoConflict(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn":      "alice@tcp(db.internal:3306)/finance",
			"host":     "db.internal",
			"port":     "3306",
			"database": "finance",
			"tls":      "required",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.TLSMode != TLSModeRequired {
		t.Fatalf("TLSMode = %v, want TLSModeRequired (individual fills DSN gap)", cfg.TLSMode)
	}
}

func TestMySQL_ParseConfig_PoolTunables_AppliesDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "3306",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.PoolSize != 10 {
		t.Errorf("PoolSize default = %d, want 10", cfg.PoolSize)
	}
	if cfg.MaxIdleConns != 5 {
		t.Errorf("MaxIdleConns default = %d, want 5", cfg.MaxIdleConns)
	}
	if cfg.MaxLifetime != time.Hour {
		t.Errorf("MaxLifetime default = %v, want 1h", cfg.MaxLifetime)
	}
	if cfg.IdleTimeout != 10*time.Minute {
		t.Errorf("IdleTimeout default = %v, want 10m", cfg.IdleTimeout)
	}
}

func TestMySQL_ParseConfig_StatementTimeoutDefault(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "3306",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.StatementTimeout != 30*time.Second {
		t.Errorf("StatementTimeout default = %v, want 30s", cfg.StatementTimeout)
	}
}

func TestMySQL_ParseConfig_MaxInFlightDefault(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "3306",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.MaxInFlight != 1000 {
		t.Errorf("MaxInFlight default = %d, want 1000", cfg.MaxInFlight)
	}
}

func TestMySQL_ParseConfig_PoolTunables_AcceptsExplicit(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":              "db.internal",
			"port":              "3306",
			"database":          "finance",
			"pool_size":         "25",
			"max_idle_conns":    "8",
			"max_lifetime":      "2h",
			"idle_timeout":      "30m",
			"statement_timeout": "45s",
			"max_in_flight":     "2000",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.PoolSize != 25 || cfg.MaxIdleConns != 8 || cfg.MaxLifetime != 2*time.Hour ||
		cfg.IdleTimeout != 30*time.Minute || cfg.StatementTimeout != 45*time.Second ||
		cfg.MaxInFlight != 2000 {
		t.Fatalf("unexpected tunables: %+v", cfg)
	}
}

func TestMySQL_ParseConfig_ReadOnlyFlag(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want bool
	}{
		{"true", true},
		{"1", true},
		{"false", false},
		{"0", false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.in, func(t *testing.T) {
			t.Parallel()
			cfg, err := ParseMyConfig(core.ConnectionConfig{
				Options: map[string]string{
					"host":      "db.internal",
					"port":      "3306",
					"database":  "finance",
					"read_only": tc.in,
				},
			})
			if err != nil {
				t.Fatalf("ParseMyConfig: unexpected error: %v", err)
			}
			if cfg.ReadOnly != tc.want {
				t.Errorf("ReadOnly = %v, want %v", cfg.ReadOnly, tc.want)
			}
		})
	}
}

func TestMySQL_ParseConfig_SecretRef_FromCfg(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		SecretRef: "vault://kv/data/db",
		Options: map[string]string{
			"host":       "db.internal",
			"port":       "3306",
			"database":   "finance",
			"secret_ref": "should_be_ignored",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.SecretRef != "vault://kv/data/db" {
		t.Errorf("SecretRef = %q, want vault://kv/data/db", cfg.SecretRef)
	}
}

func TestMySQL_ParseConfig_SecretRef_FromOptions(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":       "db.internal",
			"port":       "3306",
			"database":   "finance",
			"secret_ref": "aws-sm://prod/db",
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.SecretRef != "aws-sm://prod/db" {
		t.Errorf("SecretRef = %q, want aws-sm://prod/db", cfg.SecretRef)
	}
}

func TestMySQL_ParseConfig_SSLPinning_AcceptsValidHex(t *testing.T) {
	t.Parallel()
	pin := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cfg, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "db.internal",
			"port":                      "3306",
			"database":                  "finance",
			"pinned_server_cert_sha256": pin,
		},
	})
	if err != nil {
		t.Fatalf("ParseMyConfig: unexpected error: %v", err)
	}
	if cfg.PinnedServerCertSHA256 != pin {
		t.Errorf("PinnedServerCertSHA256 = %q, want %q", cfg.PinnedServerCertSHA256, pin)
	}
}

func TestMySQL_VerifyPinnedCert_Match(t *testing.T) {
	t.Parallel()
	leaf := selfSignedLeafDER(t)
	sum := sha256.Sum256(leaf)
	pin := hex.EncodeToString(sum[:])
	if err := VerifyPinnedCert(leaf, pin); err != nil {
		t.Fatalf("VerifyPinnedCert: want nil on matching pin, got %v", err)
	}
}

func TestMySQL_VerifyPinnedCert_Mismatch(t *testing.T) {
	t.Parallel()
	leaf := selfSignedLeafDER(t)
	wrongPin := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	err := VerifyPinnedCert(leaf, wrongPin)
	if err == nil {
		t.Fatal("VerifyPinnedCert: want error on mismatch, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("VerifyPinnedCert: want *core.Error, got %T", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("Code = %v, want PERMISSION_DENIED", ce.Code)
	}
}

func TestMySQL_VerifyPinnedCert_EmptyPinDisabled(t *testing.T) {
	t.Parallel()
	if err := VerifyPinnedCert([]byte("anything"), ""); err != nil {
		t.Fatalf("VerifyPinnedCert with empty pin: want nil, got %v", err)
	}
}

func selfSignedLeafDER(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	return der
}
