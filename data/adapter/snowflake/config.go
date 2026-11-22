package snowflake

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"time"
)

type Environment string

const (
	EnvProduction  Environment = "production"
	EnvStaging     Environment = "staging"
	EnvDevelopment Environment = "development"
)

const defaultQueryTimeoutDur = 5 * time.Minute

type Config struct {
	Account        string
	User           string
	Warehouse      string
	Role           string
	Database       string
	Schema         string
	Auth           AuthStrategy
	PrivateKeyPath string
	// PrivateKeyPEM wins over PrivateKeyPath.
	PrivateKeyPEM              string
	PrivateKeyPassphraseSource string
	PasswordSource             string
	OAuthTokenSource           string
	Region                     string
	Host                       string
	Environment                Environment
	DefaultQueryTimeout        time.Duration

	// DialFunc, when set, opens every SDK connection so the host's address guard covers an operator-typed Host.
	DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// Nil resolves env:NAME, env://NAME, file:PATH and file://PATH labels.
	ResolveCredential func(source string) (string, error)
}

func (c Config) Validate() (Config, error) {
	var errs []error
	for _, f := range []struct {
		name string
		val  string
	}{
		{"Account", c.Account},
		{"User", c.User},
		{"Warehouse", c.Warehouse},
		{"Role", c.Role},
		{"Database", c.Database},
		{"Schema", c.Schema},
	} {
		if f.val == "" {
			errs = append(errs, fmt.Errorf("snowflake: %s is required", f.name))
		}
	}
	if err := validateAuth(c); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return c.WithDefaults(), nil
}

func validateAuth(c Config) error {
	switch c.Auth {
	case 0:
		return errors.New("snowflake: Auth is required")
	case AuthKeyPair:
		if len(c.PrivateKeyPEM) > 0 {
			return nil
		}
		if c.PrivateKeyPath == "" {
			return errors.New("snowflake: PrivateKeyPath required for key_pair auth")
		}
		if _, err := os.Stat(c.PrivateKeyPath); err != nil {
			if os.IsNotExist(err) {
				return fmt.Errorf("snowflake: private key %q not found", c.PrivateKeyPath)
			}
			return fmt.Errorf("snowflake: private key %q not readable: %w", c.PrivateKeyPath, err)
		}
		return nil
	case AuthOAuth:
		if c.OAuthTokenSource == "" {
			return errors.New("snowflake: OAuthTokenSource required for oauth auth")
		}
		return nil
	case AuthPassword:
		if c.PasswordSource == "" {
			return errors.New("snowflake: PasswordSource required for password auth")
		}
		return nil
	default:
		return fmt.Errorf("snowflake: unknown auth strategy %s", c.Auth.String())
	}
}

func (c Config) WithDefaults() Config {
	if c.DefaultQueryTimeout <= 0 {
		c.DefaultQueryTimeout = defaultQueryTimeoutDur
	}
	if c.Environment == "" {
		c.Environment = EnvDevelopment
	}
	return c
}

func (c Config) StartupWarnings() []string {
	if c.Environment != EnvProduction {
		return nil
	}
	if c.Auth == AuthPassword {
		return []string{
			"snowflake: password authentication not recommended in production; " +
				"prefer key_pair auth",
		}
	}
	return nil
}
