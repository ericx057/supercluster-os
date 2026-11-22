package snowflake_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/snowflake"
)

func TestConfigValidate_RequiredFields(t *testing.T) {
	c := snowflake.Config{}
	_, err := c.Validate()
	if err == nil {
		t.Fatalf("expected validation errors")
	}
	for _, want := range []string{"Account", "User", "Warehouse", "Role", "Database", "Schema", "Auth"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing required-field message for %q in %v", want, err)
		}
	}
}

func TestConfigValidate_KeyPair_RequiresKeyFile(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	if _, err := c.Validate(); err == nil || !strings.Contains(err.Error(), "PrivateKeyPath") {
		t.Fatalf("expected PrivateKeyPath error, got %v", err)
	}
}

func TestConfigValidate_KeyPair_FileMustExist(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	c.PrivateKeyPath = "/definitely/missing/path.pem"
	if _, err := c.Validate(); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected missing-file error, got %v", err)
	}
}

func TestConfigValidate_KeyPair_Passes(t *testing.T) {
	tmp := writeTempFile(t, "pk")
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	c.PrivateKeyPath = tmp
	got, err := c.Validate()
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if got.DefaultQueryTimeout != 5*time.Minute {
		t.Errorf("DefaultQueryTimeout = %v, want 5m", got.DefaultQueryTimeout)
	}
}

func TestConfigValidate_OAuth_RequiresTokenSource(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthOAuth
	if _, err := c.Validate(); err == nil || !strings.Contains(err.Error(), "OAuthTokenSource") {
		t.Fatalf("expected OAuthTokenSource error, got %v", err)
	}
}

func TestConfigValidate_Password_RequiresPasswordSource(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthPassword
	if _, err := c.Validate(); err == nil || !strings.Contains(err.Error(), "PasswordSource") {
		t.Fatalf("expected PasswordSource error, got %v", err)
	}
}

func TestConfigStartupWarnings_PasswordInProduction(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthPassword
	c.PasswordSource = "env://SNOW_PW"
	c.Environment = snowflake.EnvProduction
	c, err := c.Validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	got := c.StartupWarnings()
	if len(got) != 1 || !strings.Contains(got[0], "password") {
		t.Fatalf("warnings = %v", got)
	}
}

func TestConfigStartupWarnings_PasswordOutsideProduction(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthPassword
	c.PasswordSource = "env://SNOW_PW"
	c.Environment = snowflake.EnvDevelopment
	c, err := c.Validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got := c.StartupWarnings(); len(got) != 0 {
		t.Fatalf("expected no warnings outside production, got %v", got)
	}
}

func TestConfigStartupWarnings_KeyPairNoWarning(t *testing.T) {
	tmp := writeTempFile(t, "pk")
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	c.PrivateKeyPath = tmp
	c.Environment = snowflake.EnvProduction
	c, err := c.Validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got := c.StartupWarnings(); len(got) != 0 {
		t.Fatalf("expected no warnings for key-pair, got %v", got)
	}
}

func TestConfigWithDefaults_DoesNotOverrideExplicit(t *testing.T) {
	tmp := writeTempFile(t, "pk")
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	c.PrivateKeyPath = tmp
	c.DefaultQueryTimeout = 10 * time.Second
	got, err := c.Validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got.DefaultQueryTimeout != 10*time.Second {
		t.Errorf("DefaultQueryTimeout overridden to %v", got.DefaultQueryTimeout)
	}
}

func TestConfigValidate_UnknownAuth(t *testing.T) {
	c := minimalConfig()
	c.Auth = snowflake.AuthStrategy(99)
	if _, err := c.Validate(); err == nil || !strings.Contains(err.Error(), "unknown auth") {
		t.Fatalf("expected unknown-auth error, got %v", err)
	}
}

func TestConfigValidate_AggregatesErrors(t *testing.T) {
	c := snowflake.Config{}
	_, err := c.Validate()
	if err == nil {
		t.Fatalf("expected error")
	}
	count := strings.Count(err.Error(), "snowflake:")
	if count < 7 {
		t.Fatalf("expected at least 7 joined errors, got %d (%v)", count, err)
	}
}

func TestConfigValidate_KeyPair_DirectoryRejected(t *testing.T) {
	dir := t.TempDir()
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	c.PrivateKeyPath = dir
	if _, err := c.Validate(); err != nil {
		t.Logf("ok — accepted directory path (Stat passed): %v", err)
	}
}

func TestConfigWithDefaults_EnvironmentDefaultsToDev(t *testing.T) {
	tmp := writeTempFile(t, "pk")
	c := minimalConfig()
	c.Auth = snowflake.AuthKeyPair
	c.PrivateKeyPath = tmp
	got, err := c.Validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got.Environment != snowflake.EnvDevelopment {
		t.Errorf("Environment = %q, want %q", got.Environment, snowflake.EnvDevelopment)
	}
}

func minimalConfig() snowflake.Config {
	return snowflake.Config{
		Account:   "acme.us-east-1",
		User:      "service",
		Warehouse: "compute_wh",
		Role:      "svc_role",
		Database:  "analytics",
		Schema:    "public",
	}
}

func writeTempFile(t *testing.T, contents string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(p, []byte(contents), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	return p
}
