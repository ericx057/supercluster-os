package postgres

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type TLSMode int

const (
	TLSModeUnspecified TLSMode = iota
	TLSModeDisable
	TLSModePrefer
	TLSModeRequire
	TLSModeVerifyCA
	TLSModeVerifyFull
)

func (m TLSMode) String() string {
	switch m {
	case TLSModeDisable:
		return "disable"
	case TLSModePrefer:
		return "prefer"
	case TLSModeRequire:
		return "require"
	case TLSModeVerifyCA:
		return "verify-ca"
	case TLSModeVerifyFull:
		return "verify-full"
	default:
		return "unspecified"
	}
}

func ParseTLSMode(s string) (TLSMode, error) {
	switch s {
	case "disable":
		return TLSModeDisable, nil
	case "prefer":
		return TLSModePrefer, nil
	case "require":
		return TLSModeRequire, nil
	case "verify-ca":
		return TLSModeVerifyCA, nil
	case "verify-full":
		return TLSModeVerifyFull, nil
	default:
		return TLSModeUnspecified, core.New(core.INVALID_QUERY, "unknown_tls_mode")
	}
}

const (
	defaultPostgresPort     = 5432
	defaultPoolSize         = 10
	defaultMaxLifetime      = time.Hour
	defaultIdleTimeout      = 10 * time.Minute
	defaultStatementTimeout = 30 * time.Second
	defaultMaxInFlight      = 1000
)

var pinHexRE = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

type PgConfig struct {
	// Never parsed from options: which networks a source may reach is the host's decision.
	DialFunc  func(ctx context.Context, network, addr string) (net.Conn, error)
	Host      string
	Port      uint16
	User      string
	Database  string
	SecretRef string
	// Set programmatically, never parsed from a DSN or options. Never log a PgConfig.
	Password               string
	TLSMode                TLSMode
	PinnedServerCertSHA256 string
	PoolSize               int
	MaxLifetime            time.Duration
	IdleTimeout            time.Duration
	StatementTimeout       time.Duration
	MaxInFlight            int
	ReadOnly               bool
}

func ParsePgConfig(cfg core.ConnectionConfig) (PgConfig, error) {
	opts := cfg.Options
	if opts == nil {
		opts = map[string]string{}
	}

	var out PgConfig
	var dsnHost, dsnDB, dsnUser string
	var dsnPort uint16
	var dsnTLS TLSMode
	var hasDSNTLS bool
	hasDSN := opts["dsn"] != ""

	if hasDSN {
		var err error
		dsnHost, dsnPort, dsnUser, dsnDB, dsnTLS, hasDSNTLS, err = parseDSN(opts["dsn"])
		if err != nil {
			return PgConfig{}, err
		}
	}

	optHost := opts["host"]
	optDB := opts["database"]
	optUser := opts["user"]

	var optPort uint16
	if ps := opts["port"]; ps != "" {
		p, err := strconv.ParseUint(ps, 10, 16)
		if err != nil {
			return PgConfig{}, core.New(core.INVALID_QUERY, "invalid_port")
		}
		optPort = uint16(p)
	}

	var optTLS TLSMode
	var hasOptTLS bool
	if sm := opts["sslmode"]; sm != "" {
		var err error
		optTLS, err = ParseTLSMode(sm)
		if err != nil {
			return PgConfig{}, err
		}
		hasOptTLS = true
	}

	if hasDSN {
		if optHost != "" && optHost != dsnHost {
			return PgConfig{}, core.New(core.INVALID_QUERY, "config_dsn_field_conflict")
		}
		if optPort != 0 && optPort != dsnPort {
			return PgConfig{}, core.New(core.INVALID_QUERY, "config_dsn_field_conflict")
		}
		if optDB != "" && optDB != dsnDB {
			return PgConfig{}, core.New(core.INVALID_QUERY, "config_dsn_field_conflict")
		}
		out.Host = dsnHost
		out.Port = dsnPort
		out.User = dsnUser
		out.Database = dsnDB

		switch {
		case hasDSNTLS && hasOptTLS && dsnTLS != optTLS:
			return PgConfig{}, core.New(core.INVALID_QUERY, "config_dsn_field_conflict")
		case hasOptTLS:
			out.TLSMode = optTLS
		case hasDSNTLS:
			out.TLSMode = dsnTLS
		}
	} else {
		if optHost == "" && cfg.Endpoint != "" {
			h, p, err := net.SplitHostPort(cfg.Endpoint)
			if err != nil {
				return PgConfig{}, core.New(core.INVALID_QUERY, "invalid_endpoint")
			}
			port, err := strconv.ParseUint(p, 10, 16)
			if err != nil || port == 0 || (optPort != 0 && uint16(port) != optPort) {
				return PgConfig{}, core.New(core.INVALID_QUERY, "invalid_endpoint")
			}
			optHost, optPort = h, uint16(port)
		}
		out.Host = optHost
		out.Port = optPort
		out.User = optUser
		out.Database = optDB
		if hasOptTLS {
			out.TLSMode = optTLS
		}
	}

	if out.Host == "" {
		return PgConfig{}, core.New(core.INVALID_QUERY, "missing_host")
	}
	if out.Database == "" {
		return PgConfig{}, core.New(core.INVALID_QUERY, "missing_database")
	}
	if out.Port == 0 {
		return PgConfig{}, core.New(core.INVALID_QUERY, "invalid_port_zero")
	}

	if pin := opts["pinned_server_cert_sha256"]; pin != "" {
		if !pinHexRE.MatchString(pin) {
			return PgConfig{}, core.New(core.INVALID_QUERY, "malformed_pin_hex")
		}
		out.PinnedServerCertSHA256 = strings.ToLower(pin)
	}

	var err error
	out.PoolSize, err = intDefault(opts["pool_size"], defaultPoolSize, "pool_size")
	if err != nil {
		return PgConfig{}, err
	}
	out.MaxLifetime, err = durationDefault(opts["max_lifetime"], defaultMaxLifetime, "max_lifetime")
	if err != nil {
		return PgConfig{}, err
	}
	out.IdleTimeout, err = durationDefault(opts["idle_timeout"], defaultIdleTimeout, "idle_timeout")
	if err != nil {
		return PgConfig{}, err
	}

	out.StatementTimeout, err = durationDefault(opts["statement_timeout"], defaultStatementTimeout, "statement_timeout")
	if err != nil {
		return PgConfig{}, err
	}
	out.MaxInFlight, err = intDefault(opts["max_in_flight"], defaultMaxInFlight, "max_in_flight")
	if err != nil {
		return PgConfig{}, err
	}

	if ro := opts["read_only"]; ro != "" {
		switch ro {
		case "true", "1":
			out.ReadOnly = true
		case "false", "0":
			out.ReadOnly = false
		default:
			return PgConfig{}, core.New(core.INVALID_QUERY, "invalid_read_only_value")
		}
	}

	if cfg.SecretRef != "" {
		out.SecretRef = cfg.SecretRef
	} else if sr := opts["secret_ref"]; sr != "" {
		out.SecretRef = sr
	}

	return out, nil
}

func parseDSN(dsn string) (host string, port uint16, user, database string, tls TLSMode, hasTLS bool, err error) {
	u, e := url.Parse(dsn)
	if e != nil {
		return "", 0, "", "", TLSModeUnspecified, false,
			core.New(core.INVALID_QUERY, "malformed_dsn")
	}
	if u.Hostname() == "" {
		return "", 0, "", "", TLSModeUnspecified, false,
			core.New(core.INVALID_QUERY, "dsn_missing_host")
	}
	host = u.Hostname()

	if u.Port() != "" {
		p, e := strconv.ParseUint(u.Port(), 10, 16)
		if e != nil {
			return "", 0, "", "", TLSModeUnspecified, false,
				core.New(core.INVALID_QUERY, "dsn_invalid_port")
		}
		port = uint16(p)
	} else {
		port = defaultPostgresPort
	}

	user = u.User.Username()

	database = strings.TrimPrefix(u.Path, "/")

	if sm := u.Query().Get("sslmode"); sm != "" {
		tls, err = ParseTLSMode(sm)
		if err != nil {
			return "", 0, "", "", TLSModeUnspecified, false, err
		}
		hasTLS = true
	}
	return host, port, user, database, tls, hasTLS, nil
}

func intDefault(s string, fallback int, name string) (int, error) {
	if s == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, core.New(core.INVALID_QUERY, "config_invalid_"+name)
	}
	return n, nil
}

func durationDefault(s string, fallback time.Duration, name string) (time.Duration, error) {
	if s == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, core.New(core.INVALID_QUERY, "config_invalid_"+name)
	}
	return d, nil
}

func VerifyPinnedCert(rawLeafCertDER []byte, pinSHA256 string) error {
	if pinSHA256 == "" {
		return nil
	}
	pinBytes, err := hex.DecodeString(pinSHA256)
	if err != nil || len(pinBytes) != sha256.Size {
		return core.New(core.PERMISSION_DENIED, "cert_pin_mismatch")
	}
	sum := sha256.Sum256(rawLeafCertDER)
	if subtle.ConstantTimeCompare(sum[:], pinBytes) != 1 {
		return core.New(core.PERMISSION_DENIED, "cert_pin_mismatch")
	}
	return nil
}
