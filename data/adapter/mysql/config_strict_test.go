package mysql

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func assertInvalidQuery(t *testing.T, err error, wantMsg string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want INVALID_QUERY with message %q, got nil", wantMsg)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Fatalf("Code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != wantMsg {
		t.Fatalf("Message = %q, want %q", ce.Message, wantMsg)
	}
}

func TestMySQL_ParseConfig_DSNFieldConflict_Host(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn":  "alice@tcp(a.internal:3306)/finance",
			"host": "b.internal",
		},
	})
	assertInvalidQuery(t, err, "config_dsn_field_conflict")
}

func TestMySQL_ParseConfig_DSNFieldConflict_Port(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn":  "alice@tcp(a.internal:3306)/finance",
			"host": "a.internal",
			"port": "9999",
		},
	})
	assertInvalidQuery(t, err, "config_dsn_field_conflict")
}

func TestMySQL_ParseConfig_DSNFieldConflict_DB(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn":      "alice@tcp(a.internal:3306)/finance",
			"database": "other_db",
		},
	})
	assertInvalidQuery(t, err, "config_dsn_field_conflict")
}

func TestMySQL_ParseConfig_DSNFieldConflict_TLS(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn": "alice@tcp(a.internal:3306)/finance?tls=true",
			"tls": "false",
		},
	})
	assertInvalidQuery(t, err, "config_dsn_field_conflict")
}

func TestMySQL_ParseConfig_MissingHost(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"database": "finance",
		},
	})
	assertInvalidQuery(t, err, "missing_host")
}

func TestMySQL_ParseConfig_MissingDatabase(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host": "db.internal",
			"port": "3306",
		},
	})
	assertInvalidQuery(t, err, "missing_database")
}

func TestMySQL_ParseConfig_PortZero(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "0",
			"database": "finance",
		},
	})
	assertInvalidQuery(t, err, "invalid_port_zero")
}

func TestMySQL_ParseConfig_MalformedDSN(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"dsn": "garbage-string",
		},
	})
	assertInvalidQuery(t, err, "malformed_dsn")
}

func TestMySQL_ParseConfig_MalformedPin(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":                      "db.internal",
			"port":                      "3306",
			"database":                  "finance",
			"pinned_server_cert_sha256": "not_hex",
		},
	})
	assertInvalidQuery(t, err, "malformed_pin_hex")
}

func TestMySQL_ParseConfig_InvalidPoolSize(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":      "db.internal",
			"port":      "3306",
			"database":  "finance",
			"pool_size": "abc",
		},
	})
	assertInvalidQuery(t, err, "config_invalid_pool_size")
}

func TestMySQL_ParseConfig_InvalidStatementTimeout(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":              "db.internal",
			"port":              "3306",
			"database":          "finance",
			"statement_timeout": "fifteen seconds",
		},
	})
	assertInvalidQuery(t, err, "config_invalid_statement_timeout")
}

func TestMySQL_ParseConfig_InvalidReadOnly(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":      "db.internal",
			"port":      "3306",
			"database":  "finance",
			"read_only": "yes",
		},
	})
	assertInvalidQuery(t, err, "invalid_read_only_value")
}

func TestMySQL_ParseConfig_InvalidTLSMode(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "3306",
			"database": "finance",
			"tls":      "bogus",
		},
	})
	assertInvalidQuery(t, err, "unknown_tls_mode")
}

func TestMySQL_ParseConfig_InvalidPortString(t *testing.T) {
	t.Parallel()
	_, err := ParseMyConfig(core.ConnectionConfig{
		Options: map[string]string{
			"host":     "db.internal",
			"port":     "abc",
			"database": "finance",
		},
	})
	assertInvalidQuery(t, err, "invalid_port")
}
