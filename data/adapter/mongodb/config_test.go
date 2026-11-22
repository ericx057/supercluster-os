package mongodb

import (
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMongoDB_ParseTLSMode_validStrings(t *testing.T) {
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

func TestMongoDB_TLSMode_String_roundtrip(t *testing.T) {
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

func TestMongoDB_ParseTLSMode_UnknownIsInvalidQuery(t *testing.T) {
	t.Parallel()
	_, err := ParseTLSMode("definitely-not-a-mode")
	if err == nil {
		t.Fatal("ParseTLSMode: want error on unknown mode, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_URI_Standalone(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"uri": "mongodb://alice@db.internal:27018/finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.Host != "db.internal" {
		t.Errorf("Host = %q, want db.internal", cfg.Host)
	}
	if cfg.Port != 27018 {
		t.Errorf("Port = %d, want 27018", cfg.Port)
	}
	if cfg.User != "alice" {
		t.Errorf("User = %q, want alice", cfg.User)
	}
	if cfg.Database != "finance" {
		t.Errorf("Database = %q, want finance", cfg.Database)
	}
	if cfg.URI == "" {
		t.Error("URI should be retained on the parsed config")
	}
}

func TestMongoDB_ParseConfig_URI_DefaultPort(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"uri": "mongodb://alice@db.internal/finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.Port != 27017 {
		t.Errorf("Port = %d, want 27017 default", cfg.Port)
	}
}

func TestMongoDB_ParseConfig_URI_ReplicaSet(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"uri": "mongodb://db.internal:27017/finance?replicaSet=rs0",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.ReplicaSet != "rs0" {
		t.Errorf("ReplicaSet = %q, want rs0", cfg.ReplicaSet)
	}
}

func TestMongoDB_ParseConfig_URI_MalformedRejected(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"uri": "this-is-not-a-uri",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on malformed URI, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_IndividualFields(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":        "db.internal",
			"port":        "27017",
			"user":        "alice",
			"database":    "finance",
			"replica_set": "rs0",
			"tls":         "verify-full",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.Host != "db.internal" || cfg.Port != 27017 || cfg.User != "alice" ||
		cfg.Database != "finance" || cfg.ReplicaSet != "rs0" || cfg.TLSMode != TLSModeVerifyFull {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestMongoDB_ParseConfig_InvalidPort(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "not-a-number",
			"database": "finance",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on invalid port, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_MissingHost(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"database": "finance",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on missing host, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_MissingDatabase(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host": "db.internal",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on missing database, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_URI_HostConflict(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"uri":  "mongodb://alice@db.internal:27017/finance",
			"host": "different.host",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on host conflict, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_URI_PlusIndividualNoConflict(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"uri":      "mongodb://alice@db.internal:27017/finance",
			"host":     "db.internal",
			"port":     "27017",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.Host != "db.internal" || cfg.Port != 27017 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestMongoDB_ParseConfig_PoolTunables_AppliesDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "27017",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.PoolSize != 10 {
		t.Errorf("PoolSize default = %d, want 10", cfg.PoolSize)
	}
	if cfg.MaxLifetime != time.Hour {
		t.Errorf("MaxLifetime default = %v, want 1h", cfg.MaxLifetime)
	}
	if cfg.IdleTimeout != 10*time.Minute {
		t.Errorf("IdleTimeout default = %v, want 10m", cfg.IdleTimeout)
	}
}

func TestMongoDB_ParseConfig_StatementTimeoutDefault(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.StatementTimeout != 30*time.Second {
		t.Errorf("StatementTimeout default = %v, want 30s", cfg.StatementTimeout)
	}
}

func TestMongoDB_ParseConfig_MaxInFlightDefault(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.MaxInFlight != 1000 {
		t.Errorf("MaxInFlight default = %d, want 1000", cfg.MaxInFlight)
	}
}

func TestMongoDB_ParseConfig_SampleSizeDefault(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.SampleSize != 100 {
		t.Errorf("SampleSize default = %d, want 100", cfg.SampleSize)
	}
}

func TestMongoDB_ParseConfig_PoolTunables_AcceptsExplicit(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":              "db.internal",
			"port":              "27017",
			"database":          "finance",
			"pool_size":         "25",
			"max_lifetime":      "2h",
			"idle_timeout":      "30m",
			"statement_timeout": "45s",
			"max_in_flight":     "2000",
			"sample_size":       "250",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.PoolSize != 25 || cfg.MaxLifetime != 2*time.Hour ||
		cfg.IdleTimeout != 30*time.Minute || cfg.StatementTimeout != 45*time.Second ||
		cfg.MaxInFlight != 2000 || cfg.SampleSize != 250 {
		t.Fatalf("unexpected tunables: %+v", cfg)
	}
}

func TestMongoDB_ParseConfig_PoolSizeZeroRejected(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":      "db.internal",
			"database":  "finance",
			"pool_size": "0",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on pool_size=0, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_PoolSizeNegativeRejected(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":      "db.internal",
			"database":  "finance",
			"pool_size": "-1",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on pool_size=-1, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_MalformedDurationRejected(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":         "db.internal",
			"database":     "finance",
			"max_lifetime": "not-a-duration",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on malformed duration, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_ReadOnlyFlag(t *testing.T) {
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
			cfg, err := ParseMongoConfig(core.ConnectionConfig{
				Options: map[string]string{
					"host":      "db.internal",
					"database":  "finance",
					"read_only": tc.in,
				},
			})
			if err != nil {
				t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
			}
			if cfg.ReadOnly != tc.want {
				t.Errorf("ReadOnly = %v, want %v", cfg.ReadOnly, tc.want)
			}
		})
	}
}

func TestMongoDB_ParseConfig_ReadOnly_Invalid(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":      "db.internal",
			"database":  "finance",
			"read_only": "maybe",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on invalid read_only, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_AllowScanFlag(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":       "db.internal",
			"database":   "finance",
			"allow_scan": "true",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if !cfg.AllowScan {
		t.Error("AllowScan = false, want true when explicitly enabled")
	}
}

func TestMongoDB_ParseConfig_AllowScanDefaultFalse(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.AllowScan {
		t.Error("AllowScan default = true, want false")
	}
}

func TestMongoDB_ParseConfig_SecretRef_FromCfg(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		SecretRef: "vault://kv/data/db",
		Options: map[string]string{
			"host":       "db.internal",
			"database":   "finance",
			"secret_ref": "should_be_ignored",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.SecretRef != "vault://kv/data/db" {
		t.Errorf("SecretRef = %q, want vault://kv/data/db", cfg.SecretRef)
	}
}

func TestMongoDB_ParseConfig_SecretRef_FromOptions(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":       "db.internal",
			"database":   "finance",
			"secret_ref": "aws-sm://prod/db",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.SecretRef != "aws-sm://prod/db" {
		t.Errorf("SecretRef = %q, want aws-sm://prod/db", cfg.SecretRef)
	}
}

func TestMongoDB_ParseConfig_SSLPinning_AcceptsValidHex(t *testing.T) {
	t.Parallel()
	pin := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "db.internal",
			"database":                  "finance",
			"pinned_server_cert_sha256": pin,
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.PinnedServerCertSHA256 != pin {
		t.Errorf("PinnedServerCertSHA256 = %q, want %q", cfg.PinnedServerCertSHA256, pin)
	}
}

func TestMongoDB_ParseConfig_SSLPinning_MalformedRejected(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "db.internal",
			"database":                  "finance",
			"pinned_server_cert_sha256": "not-hex",
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on malformed pin, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_ExplicitSchema_Valid(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"database": "finance",
			"explicit_schema_json": `{
				"orders": [
					{"name": "id", "data_type": "ObjectID", "nullable": false},
					{"name": "amount", "data_type": "decimal", "nullable": false}
				],
				"customers": [
					{"name": "email", "data_type": "string", "nullable": false}
				]
			}`,
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.ExplicitSchema == nil {
		t.Fatal("ExplicitSchema is nil; want decoded map")
	}
	orders, ok := cfg.ExplicitSchema["orders"]
	if !ok {
		t.Fatal("ExplicitSchema missing orders key")
	}
	if len(orders) != 2 {
		t.Fatalf("orders columns len = %d, want 2", len(orders))
	}
	if orders[0].Name != "id" || orders[0].DataType != "ObjectID" || orders[0].Nullable {
		t.Errorf("orders[0] = %+v, want id/ObjectID/false", orders[0])
	}
	customers, ok := cfg.ExplicitSchema["customers"]
	if !ok {
		t.Fatal("ExplicitSchema missing customers key")
	}
	if len(customers) != 1 || customers[0].Name != "email" {
		t.Errorf("customers = %+v, want one column 'email'", customers)
	}
}

func TestMongoDB_ParseConfig_ExplicitSchema_MalformedRejected(t *testing.T) {
	t.Parallel()
	_, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":                 "db.internal",
			"database":             "finance",
			"explicit_schema_json": `{this-is-not: valid json}`,
		},
	})
	if err == nil {
		t.Fatal("ParseMongoConfig: want error on malformed JSON, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDB_ParseConfig_ExplicitSchema_AbsentIsNil(t *testing.T) {
	t.Parallel()
	cfg, err := ParseMongoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"database": "finance",
		},
	})
	if err != nil {
		t.Fatalf("ParseMongoConfig: unexpected error: %v", err)
	}
	if cfg.ExplicitSchema != nil {
		t.Errorf("ExplicitSchema = %v, want nil when absent", cfg.ExplicitSchema)
	}
}
