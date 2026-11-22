package bigquery

import (
	"errors"
	"fmt"
	"os"
	"time"
)

type Environment string

const (
	EnvProduction  Environment = "production"
	EnvStaging     Environment = "staging"
	EnvDevelopment Environment = "development"
)

const defaultLocation = "US"

// Long enough for most analytical queries, short enough to kill a runaway before it costs much.
const defaultQueryTimeoutDur = 5 * time.Minute

type Config struct {
	Project     string
	Dataset     string
	Location    string
	Auth        AuthStrategy
	KeyFilePath string
	// KeyJSON wins over KeyFilePath.
	KeyJSON                 string
	Environment             Environment
	StreamingInsertsEnabled bool
	DefaultQueryTimeout     time.Duration
}

func (c Config) Validate() (Config, error) {
	var errs []error
	if c.Project == "" {
		errs = append(errs, errors.New("bigquery: Project is required"))
	}
	if c.Dataset == "" {
		errs = append(errs, errors.New("bigquery: Dataset is required"))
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
		return errors.New("bigquery: Auth strategy is required")
	case AuthWorkloadIdentity, AuthADC:
		return nil
	case AuthServiceAccountJSON:
		if len(c.KeyJSON) > 0 {
			return nil
		}
		if c.KeyFilePath == "" {
			return errors.New(
				"bigquery: KeyFilePath is required when Auth is service_account_json",
			)
		}
		if _, err := os.Stat(c.KeyFilePath); err != nil {
			if os.IsNotExist(err) {
				return fmt.Errorf(
					"bigquery: key file %q not found", c.KeyFilePath,
				)
			}
			return fmt.Errorf(
				"bigquery: key file %q not readable: %w", c.KeyFilePath, err,
			)
		}
		return nil
	default:
		return fmt.Errorf(
			"bigquery: unknown auth strategy %s", c.Auth.String(),
		)
	}
}

func (c Config) StartupWarnings() []string {
	if c.Environment != EnvProduction {
		return nil
	}
	switch c.Auth {
	case AuthServiceAccountJSON:
		return []string{
			"bigquery: service-account JSON authentication not recommended in production; " +
				"prefer workload identity",
		}
	case AuthADC:
		return []string{
			"bigquery: ADC (non-workload-identity) authentication is not allowed in production; " +
				"prefer workload identity",
		}
	default:
		return nil
	}
}

func (c Config) WithDefaults() Config {
	out := c
	if out.Location == "" {
		out.Location = defaultLocation
	}
	if out.DefaultQueryTimeout == 0 {
		out.DefaultQueryTimeout = defaultQueryTimeoutDur
	}
	return out
}
