package postgres

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestParsePgConfig_PoolSize_RejectsMalformed(t *testing.T) {
	t.Parallel()
	cases := []string{"notanumber", "1.5", "abc"}
	for _, val := range cases {
		val := val
		t.Run(val, func(t *testing.T) {
			t.Parallel()
			cfg := core.ConnectionConfig{
				Options: map[string]string{
					"host":      "pg.internal",
					"port":      "5432",
					"database":  "db",
					"pool_size": val,
				},
			}
			_, err := ParsePgConfig(cfg)
			if err == nil {
				t.Fatalf("pool_size=%q: expected INVALID_QUERY, got nil", val)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("pool_size=%q: want *core.Error INVALID_QUERY, got: %v", val, err)
			}
		})
	}
}

func TestParsePgConfig_MaxLifetime_RejectsMalformed(t *testing.T) {
	t.Parallel()
	cases := []string{"garbage", "1.5", "notaduration"}
	for _, val := range cases {
		val := val
		t.Run(val, func(t *testing.T) {
			t.Parallel()
			cfg := core.ConnectionConfig{
				Options: map[string]string{
					"host":         "pg.internal",
					"port":         "5432",
					"database":     "db",
					"max_lifetime": val,
				},
			}
			_, err := ParsePgConfig(cfg)
			if err == nil {
				t.Fatalf("max_lifetime=%q: expected INVALID_QUERY, got nil", val)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("max_lifetime=%q: want *core.Error INVALID_QUERY, got: %v", val, err)
			}
		})
	}
}

func TestParsePgConfig_IdleTimeout_RejectsMalformed(t *testing.T) {
	t.Parallel()
	cases := []string{"garbage", "1.5", "notaduration"}
	for _, val := range cases {
		val := val
		t.Run(val, func(t *testing.T) {
			t.Parallel()
			cfg := core.ConnectionConfig{
				Options: map[string]string{
					"host":         "pg.internal",
					"port":         "5432",
					"database":     "db",
					"idle_timeout": val,
				},
			}
			_, err := ParsePgConfig(cfg)
			if err == nil {
				t.Fatalf("idle_timeout=%q: expected INVALID_QUERY, got nil", val)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("idle_timeout=%q: want *core.Error INVALID_QUERY, got: %v", val, err)
			}
		})
	}
}

func TestParsePgConfig_StatementTimeout_RejectsMalformed(t *testing.T) {
	t.Parallel()
	cases := []string{"garbage", "1.5", "notaduration"}
	for _, val := range cases {
		val := val
		t.Run(val, func(t *testing.T) {
			t.Parallel()
			cfg := core.ConnectionConfig{
				Options: map[string]string{
					"host":              "pg.internal",
					"port":              "5432",
					"database":          "db",
					"statement_timeout": val,
				},
			}
			_, err := ParsePgConfig(cfg)
			if err == nil {
				t.Fatalf("statement_timeout=%q: expected INVALID_QUERY, got nil", val)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("statement_timeout=%q: want *core.Error INVALID_QUERY, got: %v", val, err)
			}
		})
	}
}

func TestParsePgConfig_MaxInFlight_RejectsMalformed(t *testing.T) {
	t.Parallel()
	cases := []string{"notanumber", "1.5", "abc"}
	for _, val := range cases {
		val := val
		t.Run(val, func(t *testing.T) {
			t.Parallel()
			cfg := core.ConnectionConfig{
				Options: map[string]string{
					"host":          "pg.internal",
					"port":          "5432",
					"database":      "db",
					"max_in_flight": val,
				},
			}
			_, err := ParsePgConfig(cfg)
			if err == nil {
				t.Fatalf("max_in_flight=%q: expected INVALID_QUERY, got nil", val)
			}
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
				t.Fatalf("max_in_flight=%q: want *core.Error INVALID_QUERY, got: %v", val, err)
			}
		})
	}
}

func TestParsePgConfig_DSNWithoutSSLMode_MergesIndividualSSLMode(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn":     "postgres://alice@db.example.com:5433/mydb",
			"sslmode": "require",
		},
	}
	got, err := ParsePgConfig(cfg)
	if err != nil {
		t.Fatalf("ParsePgConfig: unexpected error: %v", err)
	}
	if got.TLSMode != TLSModeRequire {
		t.Errorf("TLSMode: want %v, got %v", TLSModeRequire, got.TLSMode)
	}
	if got.Host != "db.example.com" {
		t.Errorf("Host: want %q, got %q", "db.example.com", got.Host)
	}
}

func TestParsePgConfig_DSNWithSSLMode_ConflictsWithDisagreeingIndividual(t *testing.T) {
	t.Parallel()
	cfg := core.ConnectionConfig{
		Options: map[string]string{
			"dsn":     "postgres://alice@db.example.com:5433/mydb?sslmode=require",
			"sslmode": "disable",
		},
	}
	_, err := ParsePgConfig(cfg)
	if err == nil {
		t.Fatal("expected config_dsn_field_conflict, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want *core.Error INVALID_QUERY, got: %v", err)
	}
}
