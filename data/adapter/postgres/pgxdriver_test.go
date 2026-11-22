//go:build integration

package postgres

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPgxDriverPasswordNeverEntersTheConnString(t *testing.T) {
	pgpass := filepath.Join(t.TempDir(), "pgpass")
	if err := os.WriteFile(pgpass, []byte("db.example.com:5432:sales:reader:from-pgpass\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PGPASSFILE", pgpass)
	t.Setenv("PGPASSWORD", "")
	base := PgConfig{Host: "db.example.com", Port: 5432, User: "reader", Database: "sales",
		TLSMode: TLSModeVerifyFull, PoolSize: 1, MaxLifetime: time.Hour, IdleTimeout: time.Minute}

	for _, tc := range []struct {
		name, password, want string
	}{
		{"resolved secret is the pool's password", "s3cret-from-ref", "s3cret-from-ref"},
		{"no password keeps PGPASSFILE", "", "from-pgpass"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.Password = tc.password
			if s := buildConnString(cfg); tc.password != "" && strings.Contains(s, tc.password) {
				t.Fatalf("buildConnString carries the password: %q", s)
			} else if strings.Contains(s, "password") {
				t.Fatalf("buildConnString names a password: %q", s)
			}
			drv, err := NewPgxDriver(context.Background(), cfg)
			if err != nil {
				t.Fatalf("NewPgxDriver: %v", err)
			}
			defer func() { _ = drv.Close() }()
			got := drv.(*pgxDriver).pool.Config().ConnConfig
			if got.Password != tc.want {
				t.Fatalf("pool password = %q, want %q", got.Password, tc.want)
			}
			if got.TLSConfig == nil || got.TLSConfig.ServerName != "db.example.com" {
				t.Fatalf("sslmode verify-full did not reach the pool: %+v", got.TLSConfig)
			}
		})
	}
}
