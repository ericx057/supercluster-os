package dynamodb

import (
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// The zero value is not a valid mode, so a missing default fails instead of granting ambient IAM.
type AuthMode string

const (
	AuthIAM        AuthMode = "iam"
	AuthStatic     AuthMode = "static"
	AuthAssumeRole AuthMode = "assume_role"
)

type CapacityMode string

const (
	CapacityProvisioned   CapacityMode = "provisioned"
	CapacityPayPerRequest CapacityMode = "pay_per_request"
)

// Larger values are typos, not tuning.
const maxAllowedInFlight = 1_000_000

const defaultStatementTimeout = 30 * time.Second

const defaultMaxInFlight = 1000

// Never log: SecretRef can reveal vault paths.
type DynamoConfig struct {
	Region   string
	Endpoint string

	AuthMode    AuthMode
	SecretRef   string
	RoleARN     string
	ExternalID  string
	SessionName string

	AllowScan bool

	CapacityMode CapacityMode
	Tables       []string

	MaxInFlight int

	// Zero disables the watchdog.
	StatementTimeout time.Duration

	ProvisionedRCU map[string]int64
	ProvisionedWCU map[string]int64

	// From the pk_<table> / sk_<table> options.
	KeySchemas map[string]KeySchema
}

type KeySchema struct {
	PKName string
	SKName string
}

// Rejections return INVALID_QUERY with a dynamodb_config_<rule> token
// and never echo the offending value.
func ParseDynamoConfig(cfg core.ConnectionConfig) (DynamoConfig, error) {
	opts := cfg.Options
	if opts == nil {
		opts = map[string]string{}
	}

	var out DynamoConfig

	out.Region = opts["region"]
	if out.Region == "" {
		return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_region_required")
	}

	out.Endpoint = opts["endpoint"]

	authStr := opts["auth_mode"]
	if authStr == "" {
		out.AuthMode = AuthIAM
	} else {
		switch AuthMode(authStr) {
		case AuthIAM, AuthStatic, AuthAssumeRole:
			out.AuthMode = AuthMode(authStr)
		default:
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_auth_mode_unknown")
		}
	}

	out.SecretRef = cfg.SecretRef
	out.RoleARN = opts["role_arn"]
	out.ExternalID = opts["external_id"]
	out.SessionName = opts["session_name"]

	if out.AuthMode == AuthStatic && out.SecretRef == "" {
		return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_static_requires_secret_ref")
	}
	if out.AuthMode == AuthAssumeRole && out.RoleARN == "" {
		return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_assume_role_requires_role_arn")
	}

	// Only "true"/"false": a typo must not grant Scan.
	switch opts["allow_scan"] {
	case "":
		out.AllowScan = false
	case "true":
		out.AllowScan = true
	case "false":
		out.AllowScan = false
	default:
		return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_allow_scan_invalid_bool")
	}

	capStr := opts["capacity_mode"]
	if capStr == "" {
		out.CapacityMode = CapacityPayPerRequest
	} else {
		switch CapacityMode(capStr) {
		case CapacityProvisioned, CapacityPayPerRequest:
			out.CapacityMode = CapacityMode(capStr)
		default:
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_capacity_mode_unknown")
		}
	}

	tablesRaw := opts["tables"]
	if strings.TrimSpace(tablesRaw) == "" {
		return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_tables_required")
	}
	parts := strings.Split(tablesRaw, ",")
	tables := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_tables_empty_entry")
		}
		tables = append(tables, trimmed)
	}
	out.Tables = tables

	if s := opts["statement_timeout"]; s == "" {
		out.StatementTimeout = defaultStatementTimeout
	} else {
		d, err := time.ParseDuration(s)
		if err != nil {
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_statement_timeout_invalid")
		}
		if d < 0 {
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_statement_timeout_negative")
		}
		out.StatementTimeout = d
	}

	if s := opts["max_in_flight"]; s == "" {
		out.MaxInFlight = defaultMaxInFlight
	} else {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n >= maxAllowedInFlight {
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_max_in_flight_invalid")
		}
		if n <= 0 {
			return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_max_in_flight_non_positive")
		}
		out.MaxInFlight = int(n)
	}

	for k, v := range opts {
		switch {
		case strings.HasPrefix(k, "provisioned_rcu_"):
			table := strings.TrimPrefix(k, "provisioned_rcu_")
			n, err := parseThroughput(v)
			if err != nil {
				return DynamoConfig{}, err
			}
			if out.ProvisionedRCU == nil {
				out.ProvisionedRCU = map[string]int64{}
			}
			out.ProvisionedRCU[table] = n
		case strings.HasPrefix(k, "provisioned_wcu_"):
			table := strings.TrimPrefix(k, "provisioned_wcu_")
			n, err := parseThroughput(v)
			if err != nil {
				return DynamoConfig{}, err
			}
			if out.ProvisionedWCU == nil {
				out.ProvisionedWCU = map[string]int64{}
			}
			out.ProvisionedWCU[table] = n
		case strings.HasPrefix(k, "pk_"):
			table := strings.TrimPrefix(k, "pk_")
			name := strings.TrimSpace(v)
			if table == "" || name == "" {
				return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_key_schema_invalid")
			}
			if out.KeySchemas == nil {
				out.KeySchemas = map[string]KeySchema{}
			}
			ks := out.KeySchemas[table]
			ks.PKName = name
			out.KeySchemas[table] = ks
		case strings.HasPrefix(k, "sk_"):
			table := strings.TrimPrefix(k, "sk_")
			name := strings.TrimSpace(v)
			if table == "" || name == "" {
				return DynamoConfig{}, core.New(core.INVALID_QUERY, "dynamodb_config_key_schema_invalid")
			}
			if out.KeySchemas == nil {
				out.KeySchemas = map[string]KeySchema{}
			}
			ks := out.KeySchemas[table]
			ks.SKName = name
			out.KeySchemas[table] = ks
		}
	}

	return out, nil
}

func parseThroughput(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, core.New(core.INVALID_QUERY, "dynamodb_config_provisioned_throughput_invalid")
	}
	return n, nil
}
