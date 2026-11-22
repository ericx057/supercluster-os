package mongodb

import (
	"context"
	"encoding/json"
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

	TLSModeFalse

	TLSModeTrue

	TLSModeSkipVerify

	TLSModePreferred

	TLSModeRequired

	TLSModeVerifyCA

	TLSModeVerifyFull
)

func (m TLSMode) String() string {
	switch m {
	case TLSModeFalse:
		return "false"
	case TLSModeTrue:
		return "true"
	case TLSModeSkipVerify:
		return "skip-verify"
	case TLSModePreferred:
		return "preferred"
	case TLSModeRequired:
		return "required"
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
	case "false":
		return TLSModeFalse, nil
	case "true":
		return TLSModeTrue, nil
	case "skip-verify":
		return TLSModeSkipVerify, nil
	case "preferred":
		return TLSModePreferred, nil
	case "required":
		return TLSModeRequired, nil
	case "verify-ca":
		return TLSModeVerifyCA, nil
	case "verify-full":
		return TLSModeVerifyFull, nil
	default:
		// The value is not echoed: config strings can carry operator identifiers.
		return TLSModeUnspecified, core.New(core.INVALID_QUERY, "unknown_tls_mode")
	}
}

const (
	defaultMongoPort        = 27017
	defaultPoolSize         = 10
	defaultMaxLifetime      = time.Hour
	defaultIdleTimeout      = 10 * time.Minute
	defaultStatementTimeout = 30 * time.Second
	defaultMaxInFlight      = 1000
	defaultSampleSize       = 100
)

var pinHexRE = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

type MongoConfig struct {
	// Never parsed from options: which networks a source may reach is the host's decision.
	DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// Resolved from SecretRef by the host, never parsed. Never log a MongoConfig.
	Password               string
	URI                    string
	Host                   string
	Port                   uint16
	User                   string
	Database               string
	ReplicaSet             string
	SecretRef              string
	TLSMode                TLSMode
	PinnedServerCertSHA256 string
	PoolSize               int
	MaxLifetime            time.Duration
	IdleTimeout            time.Duration
	StatementTimeout       time.Duration
	MaxInFlight            int
	SampleSize             int
	ReadOnly               bool
	AllowScan              bool
	ExplicitSchema         map[string][]core.SchemaColumn
}

func ParseMongoConfig(cfg core.ConnectionConfig) (MongoConfig, error) {
	opts := cfg.Options
	if opts == nil {
		opts = map[string]string{}
	}

	var out MongoConfig
	var uriHost, uriDB, uriUser, uriReplicaSet string
	var uriPort uint16
	var uriTLS TLSMode
	var hasURITLS bool
	hasURI := opts["uri"] != ""

	if hasURI {
		var err error
		uriHost, uriPort, uriUser, uriDB, uriReplicaSet, uriTLS, hasURITLS, err = parseURI(opts["uri"])
		if err != nil {
			return MongoConfig{}, err
		}
		out.URI = opts["uri"]
	}

	optionHost := opts["host"]
	optionDB := opts["database"]
	optionUser := opts["user"]
	optionReplicaSet := opts["replica_set"]

	var optionPort uint16
	if ps := opts["port"]; ps != "" {
		p, err := strconv.ParseUint(ps, 10, 16)
		if err != nil {
			return MongoConfig{}, core.New(core.INVALID_QUERY, "invalid_port")
		}
		optionPort = uint16(p)
	}

	var optionTLS TLSMode
	var hasOptionTLS bool
	if tm := opts["tls"]; tm != "" {
		var err error
		optionTLS, err = ParseTLSMode(tm)
		if err != nil {
			return MongoConfig{}, err
		}
		hasOptionTLS = true
	}

	if hasURI {
		if optionHost != "" && optionHost != uriHost {
			return MongoConfig{}, core.New(core.INVALID_QUERY, "config_uri_field_conflict")
		}
		if optionPort != 0 && optionPort != uriPort {
			return MongoConfig{}, core.New(core.INVALID_QUERY, "config_uri_field_conflict")
		}
		if optionDB != "" && optionDB != uriDB {
			return MongoConfig{}, core.New(core.INVALID_QUERY, "config_uri_field_conflict")
		}
		if optionReplicaSet != "" && optionReplicaSet != uriReplicaSet {
			return MongoConfig{}, core.New(core.INVALID_QUERY, "config_uri_field_conflict")
		}
		out.Host = uriHost
		out.Port = uriPort
		out.User = uriUser
		out.Database = uriDB
		out.ReplicaSet = uriReplicaSet

		switch {
		case hasURITLS && hasOptionTLS && uriTLS != optionTLS:
			return MongoConfig{}, core.New(core.INVALID_QUERY, "config_uri_field_conflict")
		case hasOptionTLS:
			out.TLSMode = optionTLS
		case hasURITLS:
			out.TLSMode = uriTLS
		}
	} else {
		out.Host = optionHost
		out.Port = optionPort
		out.User = optionUser
		out.Database = optionDB
		out.ReplicaSet = optionReplicaSet
		if hasOptionTLS {
			out.TLSMode = optionTLS
		}
		if out.Port == 0 && out.Host != "" {
			out.Port = defaultMongoPort
		}
	}

	if out.Host == "" {
		return MongoConfig{}, core.New(core.INVALID_QUERY, "missing_host")
	}
	if out.Database == "" {
		return MongoConfig{}, core.New(core.INVALID_QUERY, "missing_database")
	}
	if out.Port == 0 {
		return MongoConfig{}, core.New(core.INVALID_QUERY, "invalid_port_zero")
	}

	if pin := opts["pinned_server_cert_sha256"]; pin != "" {
		if !pinHexRE.MatchString(pin) {
			return MongoConfig{}, core.New(core.INVALID_QUERY, "malformed_pin_hex")
		}
		out.PinnedServerCertSHA256 = strings.ToLower(pin)
	}

	var err error
	out.PoolSize, err = intDefault(opts["pool_size"], defaultPoolSize, "pool_size")
	if err != nil {
		return MongoConfig{}, err
	}
	out.MaxLifetime, err = durationDefault(opts["max_lifetime"], defaultMaxLifetime, "max_lifetime")
	if err != nil {
		return MongoConfig{}, err
	}
	out.IdleTimeout, err = durationDefault(opts["idle_timeout"], defaultIdleTimeout, "idle_timeout")
	if err != nil {
		return MongoConfig{}, err
	}

	out.StatementTimeout, err = durationDefault(opts["statement_timeout"], defaultStatementTimeout, "statement_timeout")
	if err != nil {
		return MongoConfig{}, err
	}
	out.MaxInFlight, err = intDefault(opts["max_in_flight"], defaultMaxInFlight, "max_in_flight")
	if err != nil {
		return MongoConfig{}, err
	}
	out.SampleSize, err = intDefault(opts["sample_size"], defaultSampleSize, "sample_size")
	if err != nil {
		return MongoConfig{}, err
	}

	if ro := opts["read_only"]; ro != "" {
		switch ro {
		case "true", "1":
			out.ReadOnly = true
		case "false", "0":
			out.ReadOnly = false
		default:
			return MongoConfig{}, core.New(core.INVALID_QUERY, "invalid_read_only_value")
		}
	}

	if as := opts["allow_scan"]; as != "" {
		switch as {
		case "true", "1":
			out.AllowScan = true
		case "false", "0":
			out.AllowScan = false
		default:
			return MongoConfig{}, core.New(core.INVALID_QUERY, "invalid_allow_scan_value")
		}
	}

	if cfg.SecretRef != "" {
		out.SecretRef = cfg.SecretRef
	} else if sr := opts["secret_ref"]; sr != "" {
		out.SecretRef = sr
	}

	if raw := opts["explicit_schema_json"]; raw != "" {
		schema, err := parseExplicitSchema(raw)
		if err != nil {
			return MongoConfig{}, err
		}
		out.ExplicitSchema = schema
	}

	return out, nil
}

func parseURI(uri string) (host string, port uint16, user, database, replicaSet string, tls TLSMode, hasTLS bool, err error) {
	if !strings.HasPrefix(uri, "mongodb://") && !strings.HasPrefix(uri, "mongodb+srv://") {
		return "", 0, "", "", "", TLSModeUnspecified, false,
			core.New(core.INVALID_QUERY, "malformed_uri")
	}
	u, perr := url.Parse(uri)
	if perr != nil {
		return "", 0, "", "", "", TLSModeUnspecified, false,
			core.New(core.INVALID_QUERY, "malformed_uri")
	}
	host = u.Hostname()
	if host == "" {
		return "", 0, "", "", "", TLSModeUnspecified, false,
			core.New(core.INVALID_QUERY, "malformed_uri")
	}
	if portStr := u.Port(); portStr != "" {
		p, e := strconv.ParseUint(portStr, 10, 16)
		if e != nil {
			return "", 0, "", "", "", TLSModeUnspecified, false,
				core.New(core.INVALID_QUERY, "uri_invalid_port")
		}
		port = uint16(p)
	} else {
		port = defaultMongoPort
	}
	if u.User != nil {
		user = u.User.Username()
	}

	database = strings.TrimPrefix(u.Path, "/")
	if database == "" {
		return "", 0, "", "", "", TLSModeUnspecified, false,
			core.New(core.INVALID_QUERY, "malformed_uri")
	}
	q := u.Query()
	replicaSet = q.Get("replicaSet")
	if tm := q.Get("tls"); tm != "" {
		tls, err = ParseTLSMode(tm)
		if err != nil {
			return "", 0, "", "", "", TLSModeUnspecified, false, err
		}
		hasTLS = true
	}
	return host, port, user, database, replicaSet, tls, hasTLS, nil
}

func parseExplicitSchema(raw string) (map[string][]core.SchemaColumn, error) {
	var decoded map[string][]core.SchemaColumn
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&decoded); err != nil {
		return nil, core.New(core.INVALID_QUERY, "config_invalid_explicit_schema_json")
	}
	return decoded, nil
}

func intDefault(s string, def int, name string) (int, error) {
	if s == "" {
		return def, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, core.New(core.INVALID_QUERY, "config_invalid_"+name)
	}
	return n, nil
}

func durationDefault(s string, def time.Duration, name string) (time.Duration, error) {
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, core.New(core.INVALID_QUERY, "config_invalid_"+name)
	}
	return d, nil
}
